/*
 * translate the host's admission API into committed peer booking commands.
 * remember the arguments and any issued ticket before returning to ingress.
 * reconcile uncertain bookings at the original destination. consume a slot
 * through the same local table that the peer listener reserves against.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include "peer_session_admission.hpp"

#include <algorithm>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>
#include <variant>

#include "../local_session_admission.hpp"
#include "../session_ingress_receiver.hpp"
#include "../session_ticket.hpp"
#include "peer_raft_node.hpp"
#include "session_booking_wire.hpp"

namespace patchbay::transport {
namespace {

class AuthorityUnavailable : public std::runtime_error {
public:
    AuthorityUnavailable( )
        : std::runtime_error("peer booking authority unavailable") {}
};

/* reuse the local placement algorithm with commands committed through raft. */
class ReplicatedBookingAuthority {
public:
    ReplicatedBookingAuthority(PeerRaftNode& node, std::string cluster_id)
        : peer(node), cluster(std::move(cluster_id)) {}

    [[nodiscard]] v1::BookingCommandResult command(
        const SessionId& id, const v1::BookingCommand& request) {
        auto result = peer.get( ).submit(id, request);
        if (!result) {
            throw AuthorityUnavailable( );
        }
        return std::move(*result);
    }

    [[nodiscard]] std::optional<SessionBookingRecord> read_current(
        const SessionId& id, SessionGeneration generation) {
        v1::BookingCommand request;
        request.mutable_read( )->set_session_id(id.value);
        request.mutable_read( )->set_generation(generation.value);
        const auto RESULT = command(id, request);
        if (!RESULT.has_record( )) {
            return std::nullopt;
        }
        const auto KEY = decode_reservation_key(RESULT.record( ).key( ));
        if (!KEY || KEY->session_id != id ||
            KEY->session_generation != generation) {
            throw AuthorityUnavailable( );
        }
        return SessionBookingRecord{
            .key      = *KEY,
            .revision = RESULT.record( ).revision( ),
            .result   = decode_booking_outcome(RESULT.record( ).outcome( )),
        };
    }

    [[nodiscard]] SessionBookingCommit commit_booking(
        const SessionReservationKey& key,
        std::optional<std::uint64_t> revision) {
        v1::BookingCommand request;
        *request.mutable_propose( )->mutable_key( ) =
            encode_reservation_key(key);
        if (revision) {
            request.mutable_propose( )->set_expected_revision(*revision);
        }
        const auto RESULT = command(key.session_id, request);
        if (!RESULT.has_decision( ) ||
            RESULT.decision( ) >
                static_cast<std::uint32_t>(
                    SessionBookingCommit::REVISION_EXHAUSTED)) {
            throw AuthorityUnavailable( );
        }
        return static_cast<SessionBookingCommit>(RESULT.decision( ));
    }

    [[nodiscard]] SessionBookingUpdate submit_reply(
        const SessionReservationKey& key, std::uint64_t revision,
        const SessionBookingInspection& observation) {
        if (!observation.reply || observation.reply->key != key ||
            observation.authenticated_node_id != key.serving_node_id ||
            observation.authenticated_incarnation != key.serving_incarnation) {
            return SessionBookingUpdate::UNRESOLVED;
        }
        const auto OUTCOME = encode_booking_outcome(observation.reply->result);
        if (!OUTCOME) {
            return SessionBookingUpdate::UNRESOLVED;
        }
        v1::BookingCommand request;
        request.mutable_observe( )->set_expected_revision(revision);
        auto* reply            = request.mutable_observe( )->mutable_reply( );
        *reply->mutable_key( ) = encode_reservation_key(key);
        reply->set_outcome(*OUTCOME);
        reply->mutable_responder( )->set_cluster_id(cluster);
        reply->mutable_responder( )->mutable_process( )->set_node_id(
            key.serving_node_id.value);
        reply->mutable_responder( )->mutable_process( )->set_incarnation(
            key.serving_incarnation.value);
        const auto RESULT = command(key.session_id, request);
        if (!RESULT.has_decision( ) ||
            RESULT.decision( ) >
                static_cast<std::uint32_t>(
                    SessionBookingUpdate::REVISION_EXHAUSTED)) {
            throw AuthorityUnavailable( );
        }
        return static_cast<SessionBookingUpdate>(RESULT.decision( ));
    }

private:
    std::reference_wrapper<PeerRaftNode> peer;
    std::string                          cluster;
};

bool recorded(SessionBookingUpdate update) {
    return update == SessionBookingUpdate::RECORDED ||
           update == SessionBookingUpdate::ALREADY_RECORDED;
}

bool same_process(PeerControlNode& control, const NodeRegistration& local) {
    const auto MEMBER = control.member(local.node_id);
    return MEMBER && MEMBER->worker &&
           MEMBER->worker->incarnation == local.incarnation &&
           MEMBER->worker->state != PeerWorkerState::LEFT;
}

class PeerBinding final : public ClientSessionBinding {
public:
    PeerBinding(PeerRaftNode& peer, NodeRegistration registration,
                const ClientSessionIdentity& connection)
        : control(peer.control( )),
          local(std::move(registration)),
          authority(peer, local.cluster_id),
          receiver(control.get( ).destination( ), connection.session_id,
                   connection.generation) {}

    [[nodiscard]] SessionBindResult bind_session(
        const SessionAdmissionTicket& ticket) override {
        if (ticket.cluster_id != local.cluster_id ||
            ticket.serving_node_id != local.node_id ||
            ticket.serving_incarnation != local.incarnation ||
            !same_process(control.get( ), local)) {
            return SessionBindResult::REJECTED;
        }
        try {
            const auto KEY = reservation_key(ticket);
            const auto CURRENT =
                authority.read_current(KEY.session_id, KEY.session_generation);
            if (!CURRENT || CURRENT->key != KEY ||
                (CURRENT->result !=
                     SessionBookingResult{SessionReservationState::PENDING} &&
                 CURRENT->result !=
                     SessionBookingResult{SessionReservationState::BOUND}) ||
                !receiver.try_bind(KEY, CURRENT->key)) {
                return SessionBindResult::REJECTED;
            }
            return recorded(authority.submit_reply(
                       KEY, CURRENT->revision,
                       {.authenticated_node_id     = local.node_id,
                        .authenticated_incarnation = local.incarnation,
                        .reply =
                            SessionBookingReply{
                                KEY, SessionReservationState::BOUND}}))
                       ? SessionBindResult::BOUND
                       : SessionBindResult::OUTCOME_UNKNOWN;
        } catch (...) {
            return SessionBindResult::OUTCOME_UNKNOWN;
        }
    }

    void close_session( ) override { receiver.close( ); }

private:
    std::reference_wrapper<PeerControlNode> control;
    NodeRegistration                        local;
    ReplicatedBookingAuthority              authority;
    SessionIngressReceiver                  receiver;
};

v1::BookingCommand request_identity(const SessionAdmissionRequest& request) {
    v1::BookingCommand command;
    auto*              identity = command.mutable_request( );
    identity->set_request_id(request.request_id);
    identity->set_session_id(request.connection.session_id.value);
    identity->set_generation(request.connection.generation.value);
    identity->set_restrict_destinations(request.eligible_nodes.has_value( ));
    if (request.eligible_nodes) {
        for (const auto& node : *request.eligible_nodes) {
            identity->add_eligible_nodes(node.value);
        }
    }
    return command;
}

class PeerSessionAdmission final : public ClientSessionAdmission {
public:
    PeerSessionAdmission(PeerRaftNode& node, NodeRegistration registration)
        : peer(node),
          local(std::move(registration)),
          authority(node, local.cluster_id) {}

    [[nodiscard]] SessionReserveResult reserve_session(
        const SessionAdmissionRequest& request) override {
        if (request.request_id.empty( ) ||
            request.connection.session_id.value.empty( )) {
            return SessionReserveFailure::INVALID_REQUEST;
        }
        if (!same_process(peer.get( ).control( ), local)) {
            return SessionReserveFailure::AUTHORITY_UNAVAILABLE;
        }
        try {
            auto       identity = request_identity(request);
            const auto STATE =
                authority.command(request.connection.session_id, identity);
            if (!STATE.request_matches( )) {
                return SessionReserveFailure::INVALID_REQUEST;
            }
            if (STATE.request_exhausted( )) {
                return SessionReserveFailure::NO_CAPACITY;
            }
            if (STATE.has_request_ticket( )) {
                return recover_ticket(STATE.request_ticket( ));
            }
            return place(request, identity);
        } catch (...) {
            return SessionReserveFailure::OUTCOME_UNKNOWN;
        }
    }

    [[nodiscard]] std::unique_ptr<ClientSessionBinding> prepare_connection(
        const ClientSessionIdentity& connection) override {
        if (connection.session_id.value.empty( ) ||
            !same_process(peer.get( ).control( ), local)) {
            return { };
        }
        return std::make_unique<PeerBinding>(peer.get( ), local, connection);
    }

    [[nodiscard]] SessionCancelResult cancel_session(
        const SessionAdmissionTicket& ticket) override {
        if (ticket.cluster_id != local.cluster_id) {
            return SessionCancelResult::REJECTED;
        }
        try {
            const auto KEY = reservation_key(ticket);
            const auto CURRENT =
                authority.read_current(KEY.session_id, KEY.session_generation);
            if (!CURRENT || CURRENT->key != KEY) {
                return SessionCancelResult::REJECTED;
            }
            if (const auto RESULT = terminal_cancel(CURRENT->result)) {
                return *RESULT;
            }
            const auto REPLY = peer.get( ).control( ).cancel(KEY);
            if (!REPLY.reply || !recorded(authority.submit_reply(
                                    KEY, CURRENT->revision, REPLY))) {
                return SessionCancelResult::OUTCOME_UNKNOWN;
            }
            return terminal_cancel(REPLY.reply->result)
                .value_or(SessionCancelResult::OUTCOME_UNKNOWN);
        } catch (...) {
            return SessionCancelResult::OUTCOME_UNKNOWN;
        }
    }

private:
    [[nodiscard]] static std::optional<SessionCancelResult> terminal_cancel(
        const std::optional<SessionBookingResult>& outcome) {
        if (outcome == SessionBookingResult{SessionReservationState::BOUND}) {
            return SessionCancelResult::ALREADY_BOUND;
        }
        if (outcome ==
            SessionBookingResult{SessionReservationState::CANCELLED}) {
            return SessionCancelResult::CANCELLED;
        }
        if (outcome == SessionBookingResult{SessionReservationState::EXPIRED}) {
            return SessionCancelResult::EXPIRED;
        }
        return std::nullopt;
    }

    [[nodiscard]] SessionReserveResult recover_ticket(
        const v1::ReservationKey& wire) {
        const auto KEY = decode_reservation_key(wire);
        if (!KEY) {
            return SessionReserveFailure::OUTCOME_UNKNOWN;
        }
        const auto CURRENT =
            authority.read_current(KEY->session_id, KEY->session_generation);
        if (!CURRENT || CURRENT->key != *KEY) {
            return SessionReserveFailure::NO_CAPACITY;
        }
        auto ticket = admission_ticket(*KEY, local.cluster_id);
        if (CURRENT->result ==
            SessionBookingResult{SessionReservationState::BOUND}) {
            return SessionAdmissionAlreadyBound{.ticket = std::move(ticket)};
        }
        if (terminal_cancel(CURRENT->result)) {
            return SessionReserveFailure::NO_CAPACITY;
        }
        const auto REPLY = peer.get( ).control( ).inspect(*KEY);
        if (!REPLY.reply ||
            !recorded(authority.submit_reply(*KEY, CURRENT->revision, REPLY))) {
            return SessionReserveFailure::OUTCOME_UNKNOWN;
        }
        if (REPLY.reply->result ==
            SessionBookingResult{SessionReservationState::BOUND}) {
            return SessionAdmissionAlreadyBound{.ticket = std::move(ticket)};
        }
        if (REPLY.reply->result ==
            SessionBookingResult{SessionReservationState::PENDING}) {
            return ticket;
        }
        return SessionReserveFailure::NO_CAPACITY;
    }

    [[nodiscard]] std::optional<SessionReservationId> allocate_id(
        const SessionAdmissionRequest& request) {
        const auto& connection = request.connection;
        const auto  CURRENT    = authority.read_current(connection.session_id,
                                                        connection.generation);
        const std::string SUFFIX =
            CURRENT ? std::to_string(CURRENT->revision) : "initial";
        return SessionReservationId{
            .value = std::to_string(request.request_id.size( )) + ":" +
                     request.request_id + SUFFIX};
    }

    [[nodiscard]] SessionReserveResult place(
        const SessionAdmissionRequest& request, v1::BookingCommand& identity) {
        auto& control    = peer.get( ).control( );
        auto  candidates = control.session_candidates( );
        if (request.eligible_nodes) {
            const auto& eligible = *request.eligible_nodes;
            std::erase_if(
                candidates,
                [&eligible](const SessionBookingCandidate& candidate) {
                    return std::ranges::find(eligible,
                                             candidate.placement.node_id) ==
                           eligible.end( );
                });
        }
        const auto& connection = request.connection;
        const auto  RESULT     = admit_local_session(
            authority, connection.session_id, connection.generation, candidates,
            {.allocate_id = [this, &request] { return allocate_id(request); },
                  .find_endpoint =
                      [&control](const SessionReservationKey& key) {
                     return control.booking_endpoint(key);
                 }});
        if (const auto* route = std::get_if<SessionIngressRoute>(&RESULT)) {
            if (request.eligible_nodes &&
                std::ranges::find(*request.eligible_nodes,
                                  route->reservation.serving_node_id) ==
                    request.eligible_nodes->end( )) {
                return SessionReserveFailure::UNAUTHORIZED;
            }
            *identity.mutable_request( )->mutable_ticket( ) =
                encode_reservation_key(route->reservation);
        } else if (const auto* status =
                       std::get_if<SessionIngressStatus>(&RESULT);
                   status != nullptr &&
                   *status == SessionIngressStatus::NO_CANDIDATE) {
            if (missing_candidate(control, request, candidates)) {
                return SessionReserveFailure::AUTHORITY_UNAVAILABLE;
            }
            identity.mutable_request( )->set_exhausted(true);
        } else {
            const auto CURRENT = authority.read_current(connection.session_id,
                                                        connection.generation);
            if (!CURRENT ||
                CURRENT->result !=
                    SessionBookingResult{SessionReservationState::BOUND}) {
                return SessionReserveFailure::OUTCOME_UNKNOWN;
            }
            *identity.mutable_request( )->mutable_ticket( ) =
                encode_reservation_key(CURRENT->key);
        }
        const auto SAVED = authority.command(connection.session_id, identity);
        return SAVED.has_request_ticket( )
                   ? recover_ticket(SAVED.request_ticket( ))
                   : SessionReserveResult{SessionReserveFailure::NO_CAPACITY};
    }

    [[nodiscard]] static bool missing_candidate(
        const PeerControlNode& control, const SessionAdmissionRequest& request,
        const std::vector<SessionBookingCandidate>& candidates) {
        return std::ranges::any_of(
            control.active_workers( ), [&](const NodeId& worker) {
                return (!request.eligible_nodes ||
                        std::ranges::find(*request.eligible_nodes, worker) !=
                            request.eligible_nodes->end( )) &&
                       std::ranges::none_of(
                           candidates,
                           [&](const SessionBookingCandidate& candidate) {
                               return candidate.placement.node_id == worker;
                           });
            });
    }

    std::reference_wrapper<PeerRaftNode> peer;
    NodeRegistration                     local;
    ReplicatedBookingAuthority           authority;
};

}  // namespace

std::unique_ptr<ClientSessionAdmission> make_peer_client_admission(
    PeerRaftNode& node, const NodeRegistration& local) {
    return std::make_unique<PeerSessionAdmission>(node, local);
}

}  // namespace patchbay::transport
