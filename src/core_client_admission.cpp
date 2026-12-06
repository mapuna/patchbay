/*
 * implement the public session admission service using the in-memory
 * authority and destination tables. retain request identities across
 * retries. bind the ticket to one physical connection and release its
 * subscriptions when that connection closes.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <algorithm>
#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <patchbay/client_admission.hpp>
#include <patchbay/core.hpp>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "core_state.hpp"
#include "local_session_admission.hpp"
#include "session_ingress_receiver.hpp"

namespace patchbay {

bool InMemoryCore::State::Request::allows(const NodeId& node) const {
    return !eligible_nodes.has_value( ) ||
           std::ranges::find(*eligible_nodes, node) != eligible_nodes->end( );
}

struct InMemoryCore::State::Binding final : ClientSessionBinding {
    Binding(std::shared_ptr<State>            core,
            std::shared_ptr<SessionAdmission> destination, NodeId serving_node,
            NodeIncarnation              serving_incarnation,
            const ClientSessionIdentity& identity)
        : state(std::move(core)),
          admission(std::move(destination)),
          node(std::move(serving_node)),
          incarnation(std::move(serving_incarnation)),
          connection(identity),
          receiver(*admission, identity.session_id, identity.generation) {}

    ~Binding( ) override { close_session( ); }

    Binding(const Binding&)            = delete;
    Binding& operator=(const Binding&) = delete;
    Binding(Binding&&)                 = delete;
    Binding& operator=(Binding&&)      = delete;

    [[nodiscard]] SessionBindResult bind_session(
        const SessionAdmissionTicket& ticket) override {
        if (ticket.cluster_id != state->options.cluster_id ||
            ticket.serving_node_id != node ||
            ticket.serving_incarnation != incarnation ||
            ticket.connection != connection) {
            return SessionBindResult::REJECTED;
        }
        const auto             KEY = reservation_key(ticket);
        const std::shared_lock LOCK(state->mutex);
        const std::scoped_lock SERIAL(
            state->booking_stripe(connection.session_id));
        if (closed.load(std::memory_order_relaxed) ||
            state->find_node(node, incarnation) == nullptr ||
            (bound_id.has_value( ) && *bound_id != ticket.reservation_id)) {
            return SessionBindResult::REJECTED;
        }
        const auto CURRENT = state->authority.read_current(
            KEY.session_id, KEY.session_generation);
        if (!CURRENT.has_value( ) || CURRENT->key != KEY ||
            (CURRENT->result !=
                 SessionBookingResult{SessionReservationState::PENDING} &&
             CURRENT->result !=
                 SessionBookingResult{SessionReservationState::BOUND})) {
            return SessionBindResult::REJECTED;
        }
        return bind_current(ticket, *CURRENT);
    }

    void close_session( ) override {
        if (closed.load(std::memory_order_acquire)) {
            return;
        }
        const std::shared_lock LOCK(state->mutex);
        const std::scoped_lock SERIAL(
            state->booking_stripe(connection.session_id));
        if (closed.load(std::memory_order_relaxed)) {
            return;
        }
        receiver.close( );
        if (bound_id.has_value( )) {
            const std::scoped_lock CONNECTIONS(state->connections_mutex);
            state->connections.erase(*bound_id);
            bound_id.reset( );
        }
        closed.store(true, std::memory_order_release);
    }

    [[nodiscard]] SessionBindResult bind_current(
        const SessionAdmissionTicket& ticket,
        const SessionBookingRecord&   current) {
        auto                           id = ticket.reservation_id;
        const SessionBookingInspection OBSERVATION{
            .authenticated_node_id     = node,
            .authenticated_incarnation = incarnation,
            .reply                     = SessionBookingReply{current.key,
                                         SessionReservationState::BOUND},
        };
        const bool INSERTED = [&] {
            const std::scoped_lock CONNECTIONS(state->connections_mutex);
            return state->connections
                .try_emplace(id,
                             BoundConnection{.ticket = ticket, .desired = {}})
                .second;
        }( );
        auto result = SessionBindResult::REJECTED;
        try {
            if (receiver.try_bind(current.key, current.key).has_value( )) {
                result = SessionBindResult::BOUND;
            }
        } catch (...) {
            // the receiver may have consumed the slot before copying the reply.
            result = SessionBindResult::OUTCOME_UNKNOWN;
        }
        if (result == SessionBindResult::BOUND ||
            (INSERTED && result == SessionBindResult::OUTCOME_UNKNOWN &&
             admission->inspect(current.key) ==
                 SessionBookingResult{SessionReservationState::BOUND})) {
            bound_id = std::move(id);
            static_cast<void>(state->authority.submit_reply(
                current.key, current.revision, OBSERVATION));
            return result;
        }
        if (INSERTED) {
            const std::scoped_lock CONNECTIONS(state->connections_mutex);
            state->connections.erase(id);
        }
        return result;
    }

    std::shared_ptr<State>            state;
    std::shared_ptr<SessionAdmission> admission;
    NodeId                            node;
    NodeIncarnation                   incarnation;
    ClientSessionIdentity             connection;
    SessionIngressReceiver            receiver;
    std::optional<std::string>        bound_id;
    std::atomic<bool>                 closed{false};
};

struct InMemoryCore::State::AdmissionService final : ClientSessionAdmission {
    AdmissionService(std::shared_ptr<State> core, NodeId local_node,
                     NodeIncarnation local_incarnation)
        : state(std::move(core)),
          node(std::move(local_node)),
          incarnation(std::move(local_incarnation)) {}

    [[nodiscard]] SessionReserveResult reserve_session(
        const SessionAdmissionRequest& request) override {
        if (request.request_id.empty( ) ||
            request.connection.session_id.value.empty( )) {
            return SessionReserveFailure::INVALID_REQUEST;
        }
        const std::shared_lock LOCK(state->mutex);
        if (state->find_node(node, incarnation) == nullptr) {
            return SessionReserveFailure::AUTHORITY_UNAVAILABLE;
        }
        auto& saved = [&]( ) -> Request& {
            const std::scoped_lock REQUESTS(state->requests_mutex);
            return state->requests
                .try_emplace(request.request_id,
                             Request{.connection     = request.connection,
                                     .eligible_nodes = request.eligible_nodes})
                .first->second;
        }( );
        if (saved.connection != request.connection ||
            saved.eligible_nodes != request.eligible_nodes) {
            return SessionReserveFailure::INVALID_REQUEST;
        }
        const std::scoped_lock SERIAL(
            state->booking_stripe(request.connection.session_id));
        if (saved.exhausted) {
            return SessionReserveFailure::NO_CAPACITY;
        }
        if (saved.ticket.has_value( )) {
            return inspect_ticket(saved);
        }
        return place_request(saved);
    }

    [[nodiscard]] std::unique_ptr<ClientSessionBinding> prepare_connection(
        const ClientSessionIdentity& connection) override {
        if (connection.session_id.value.empty( )) {
            return { };
        }
        std::shared_ptr<SessionAdmission> destination;
        {
            const std::shared_lock LOCK(state->mutex);
            const auto*            member = state->find_node(node, incarnation);
            if (member == nullptr) {
                return { };
            }
            destination = member->admission;
        }
        return std::make_unique<Binding>(state, std::move(destination), node,
                                         incarnation, connection);
    }

    [[nodiscard]] SessionCancelResult cancel_session(
        const SessionAdmissionTicket& ticket) override {
        const std::scoped_lock LOCK(state->mutex);
        if (ticket.cluster_id != state->options.cluster_id) {
            return SessionCancelResult::REJECTED;
        }
        if (state->find_node(node, incarnation) == nullptr) {
            return SessionCancelResult::OUTCOME_UNKNOWN;
        }
        const auto KEY     = reservation_key(ticket);
        const auto CURRENT = state->authority.read_current(
            KEY.session_id, KEY.session_generation);
        const bool IS_CURRENT = CURRENT.has_value( ) && CURRENT->key == KEY;
        auto*      member =
            state->find_node(KEY.serving_node_id, KEY.serving_incarnation);
        if (IS_CURRENT && member != nullptr) {
            static_cast<void>(member->admission->try_cancel(KEY));
        }
        const auto RESULT = inspect_destination(KEY, IS_CURRENT);
        if (!RESULT.has_value( )) {
            return IS_CURRENT ? SessionCancelResult::OUTCOME_UNKNOWN
                              : SessionCancelResult::REJECTED;
        }
        if (CURRENT.has_value( ) && CURRENT->key == KEY &&
            !submit_result(*CURRENT, *RESULT)) {
            return SessionCancelResult::OUTCOME_UNKNOWN;
        }
        return cancel_status(*RESULT);
    }

    [[nodiscard]] static SessionCancelResult cancel_status(
        const SessionBookingResult& result) {
        const auto* status = std::get_if<SessionReservationState>(&result);
        if (status == nullptr) {
            return SessionCancelResult::REJECTED;
        }
        switch (*status) {
            case SessionReservationState::CANCELLED:
                return SessionCancelResult::CANCELLED;
            case SessionReservationState::BOUND:
                return SessionCancelResult::ALREADY_BOUND;
            case SessionReservationState::EXPIRED:
                return SessionCancelResult::EXPIRED;
            case SessionReservationState::PENDING:
                return SessionCancelResult::OUTCOME_UNKNOWN;
        }
        return SessionCancelResult::OUTCOME_UNKNOWN;
    }

    [[nodiscard]] SessionReserveResult inspect_ticket(Request& saved) {
        if (!saved.ticket.has_value( )) {
            return SessionReserveFailure::OUTCOME_UNKNOWN;
        }
        const auto& ticket  = *saved.ticket;
        const auto  KEY     = reservation_key(ticket);
        const auto  CURRENT = state->authority.read_current(
            KEY.session_id, KEY.session_generation);
        if (!CURRENT.has_value( )) {
            return SessionReserveFailure::OUTCOME_UNKNOWN;
        }
        if (CURRENT->key != KEY) {
            saved.exhausted = true;
            return SessionReserveFailure::NO_CAPACITY;
        }
        if (CURRENT->result ==
            SessionBookingResult{SessionReservationState::BOUND}) {
            return SessionAdmissionAlreadyBound{.ticket = ticket};
        }
        const auto RESULT = inspect_destination(KEY);
        if (!RESULT.has_value( )) {
            return SessionReserveFailure::OUTCOME_UNKNOWN;
        }
        if (!submit_result(*CURRENT, *RESULT)) {
            return SessionReserveFailure::OUTCOME_UNKNOWN;
        }
        if (*RESULT == SessionBookingResult{SessionReservationState::PENDING}) {
            if (!saved.allows(KEY.serving_node_id)) {
                return SessionReserveFailure::UNAUTHORIZED;
            }
            return ticket;
        }
        if (*RESULT == SessionBookingResult{SessionReservationState::BOUND}) {
            return SessionAdmissionAlreadyBound{.ticket = ticket};
        }
        saved.exhausted = true;
        return SessionReserveFailure::NO_CAPACITY;
    }

    [[nodiscard]] bool submit_result(const SessionBookingRecord& current,
                                     const SessionBookingResult& result) {
        const auto& key    = current.key;
        const auto  UPDATE = state->authority.submit_reply(
            key, current.revision,
            {.authenticated_node_id     = key.serving_node_id,
              .authenticated_incarnation = key.serving_incarnation,
              .reply                     = SessionBookingReply{key, result}});
        return UPDATE == SessionBookingUpdate::RECORDED ||
               UPDATE == SessionBookingUpdate::ALREADY_RECORDED;
    }

    [[nodiscard]] std::optional<SessionBookingResult> inspect_destination(
        const SessionReservationKey& key, bool committed = true) {
        const auto* member =
            state->find_node(key.serving_node_id, key.serving_incarnation);
        if (member != nullptr) {
            return member->admission->inspect(key);
        }
        const auto RETIRED = state->retired_nodes.find(
            {key.serving_node_id, key.serving_incarnation.value});
        if (RETIRED == state->retired_nodes.end( )) {
            return std::nullopt;
        }
        // this process can no longer receive a booking, including one it never
        // saw
        auto result = RETIRED->second->inspect(key);
        if (!result.has_value( ) && committed) {
            return SessionReservationState::CANCELLED;
        }
        return result;
    }

    [[nodiscard]] SessionReserveResult place_request(Request& saved) {
        const auto CURRENT = state->authority.read_current(
            saved.connection.session_id, saved.connection.generation);
        if (!CURRENT.has_value( ) && state->members.size( ) == 1) {
            // the state gate keeps this worker current while the destination
            // checks capacity and reserves the slot.
            return reserve_on_only_member(saved);
        }
        if (CURRENT.has_value( ) &&
            CURRENT->result ==
                SessionBookingResult{SessionReservationState::PENDING}) {
            saved.ticket =
                admission_ticket(CURRENT->key, state->options.cluster_id);
            auto refreshed = inspect_ticket(saved);
            if (!saved.exhausted) {
                return refreshed;
            }
            saved.ticket.reset( );
            saved.exhausted = false;
        }
        std::vector<SessionBookingCandidate> candidates;
        for (const auto& [id, member] : state->members) {
            if (!member.draining && saved.allows(id)) {
                candidates.push_back({
                    .placement   = {.node_id = id,
                                    .load    = member.admission->load( ),
                                    .session_limit =
                                        member.registration.session_limit},
                    .incarnation = member.registration.incarnation,
                });
            }
        }
        auto        result = run_admission(saved, candidates);
        const auto* status = std::get_if<SessionIngressStatus>(&result);
        if (status != nullptr &&
            *status == SessionIngressStatus::NO_CANDIDATE &&
            retry_previous_node(CURRENT, saved)) {
            result = run_admission(saved, candidates);
        }
        return save_result(saved, result);
    }

    [[nodiscard]] SessionReserveResult reserve_on_only_member(Request& saved) {
        const auto& [id, member] = *state->members.begin( );
        if (member.draining || !saved.allows(id) ||
            !member.admission->load( ).has_room(
                member.registration.session_limit)) {
            saved.exhausted = true;
            return SessionReserveFailure::NO_CAPACITY;
        }
        auto reservation = allocate_reservation_id( );
        if (!reservation.has_value( )) {
            return SessionReserveFailure::OUTCOME_UNKNOWN;
        }
        const SessionReservationKey KEY{
            .session_id          = saved.connection.session_id,
            .session_generation  = saved.connection.generation,
            .serving_node_id     = id,
            .serving_incarnation = member.registration.incarnation,
            .reservation_id      = std::move(*reservation),
        };
        if (state->authority.commit_booking(KEY, std::nullopt) !=
            SessionBookingCommit::COMMITTED) {
            return SessionReserveFailure::OUTCOME_UNKNOWN;
        }
        try {
            const auto DECISION = member.admission->reserve(KEY);
            const auto UPDATE   = state->authority.submit_reply(
                KEY, 0,
                {.authenticated_node_id     = id,
                   .authenticated_incarnation = KEY.serving_incarnation,
                   .reply = SessionBookingReply{KEY, DECISION}});
            if (UPDATE == SessionBookingUpdate::RECORDED &&
                DECISION ==
                    SessionBookingResult{SessionReservationRefusal::FULL}) {
                saved.exhausted = true;
                return SessionReserveFailure::NO_CAPACITY;
            }
            if (UPDATE == SessionBookingUpdate::RECORDED &&
                DECISION ==
                    SessionBookingResult{SessionReservationState::PENDING}) {
                saved.ticket = admission_ticket(KEY, state->options.cluster_id);
                return *saved.ticket;
            }
        } catch (...) {
            // a committed key must be reconciled on the next request.
            return SessionReserveFailure::OUTCOME_UNKNOWN;
        }
        return SessionReserveFailure::OUTCOME_UNKNOWN;
    }

    [[nodiscard]] std::optional<SessionReservationId>
    allocate_reservation_id( ) {
        auto last = state->last_reservation_id.load(std::memory_order_relaxed);
        while (last != MAX_REVISION) {
            if (state->last_reservation_id.compare_exchange_weak(
                    last, last + 1, std::memory_order_relaxed)) {
                return SessionReservationId{.value = std::to_string(last + 1)};
            }
        }
        return std::nullopt;
    }

    [[nodiscard]] bool retry_previous_node(
        const std::optional<SessionBookingRecord>& before,
        const Request&                             request) {
        if (!before.has_value( )) {
            return false;
        }
        const auto CURRENT = state->authority.read_current(
            request.connection.session_id, request.connection.generation);
        if (!CURRENT.has_value( ) || CURRENT->key != before->key ||
            !request.allows(CURRENT->key.serving_node_id)) {
            return false;
        }
        const auto POSITION = state->members.find(CURRENT->key.serving_node_id);
        if (POSITION == state->members.end( ) || POSITION->second.draining ||
            !POSITION->second.admission->load( ).has_room(
                POSITION->second.registration.session_limit)) {
            return false;
        }
        auto id = allocate_reservation_id( );
        if (!id.has_value( )) {
            return false;
        }
        auto next                = CURRENT->key;
        next.serving_incarnation = POSITION->second.registration.incarnation;
        next.reservation_id      = std::move(*id);
        // the authority replaces the key only after a definitive refusal or
        // release.
        return state->authority.commit_booking(next, CURRENT->revision) ==
               SessionBookingCommit::COMMITTED;
    }

    [[nodiscard]] LocalSessionAdmissionResult run_admission(
        const Request&                           request,
        std::span<const SessionBookingCandidate> candidates) {
        return admit_local_session(
            state->authority, request.connection.session_id,
            request.connection.generation, candidates,
            {
                .allocate_id = [this]( ) { return allocate_reservation_id( ); },
                .find_endpoint =
                    [this, &request](const SessionReservationKey& key) {
                        if (!request.allows(key.serving_node_id)) {
                            return std::optional<
                                SessionBookingReserveEndpoint>{ };
                        }
                        return reserve_endpoint(key);
                    },
            });
    }

    [[nodiscard]] SessionReserveResult save_result(
        Request& saved, const LocalSessionAdmissionResult& result) {
        if (const auto* route = std::get_if<SessionIngressRoute>(&result)) {
            saved.ticket =
                admission_ticket(route->reservation, state->options.cluster_id);
            return saved.ticket.value( );
        }
        const auto* status = std::get_if<SessionIngressStatus>(&result);
        if (status != nullptr &&
            *status == SessionIngressStatus::ALREADY_BOUND) {
            const auto CURRENT = state->authority.read_current(
                saved.connection.session_id, saved.connection.generation);
            if (CURRENT.has_value( )) {
                saved.ticket =
                    admission_ticket(CURRENT->key, state->options.cluster_id);
                return SessionAdmissionAlreadyBound{.ticket = *saved.ticket};
            }
        }
        if (status != nullptr &&
            *status == SessionIngressStatus::NO_CANDIDATE) {
            saved.exhausted = true;
            return SessionReserveFailure::NO_CAPACITY;
        }
        return SessionReserveFailure::OUTCOME_UNKNOWN;
    }

    [[nodiscard]] std::optional<SessionBookingReserveEndpoint> reserve_endpoint(
        const SessionReservationKey& key) {
        const auto* member =
            state->find_node(key.serving_node_id, key.serving_incarnation);
        if (member == nullptr) {
            const auto RESULT = inspect_destination(key);
            if (!RESULT.has_value( )) {
                return std::nullopt;
            }
            return SessionBookingReserveEndpoint{
                .node_id     = key.serving_node_id,
                .incarnation = key.serving_incarnation,
                .reserve =
                    [result = *RESULT](const SessionReservationKey& presented) {
                        return SessionBookingReply{presented, result};
                    },
            };
        }
        return SessionBookingReserveEndpoint{
            .node_id     = key.serving_node_id,
            .incarnation = key.serving_incarnation,
            .reserve =
                [member](const SessionReservationKey& presented) {
                    if (member->draining) {
                        const auto EXISTING =
                            member->admission->inspect(presented);
                        return SessionBookingReply{
                            presented,
                            EXISTING.value_or(SessionReservationRefusal::FULL)};
                    }
                    return SessionBookingReply{
                        presented, member->admission->reserve(presented)};
                },
        };
    }

    std::shared_ptr<State> state;
    NodeId                 node;
    NodeIncarnation        incarnation;
};

std::unique_ptr<ClientSessionAdmission> InMemoryCore::client_admission(
    const NodeId& node, const NodeIncarnation& incarnation) {
    const std::shared_lock LOCK(state->mutex);
    if (state->find_node(node, incarnation) == nullptr) {
        return { };
    }
    return std::make_unique<State::AdmissionService>(state, node, incarnation);
}

}  // namespace patchbay
