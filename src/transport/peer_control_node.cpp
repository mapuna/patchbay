/*
 * start one worker's peer endpoints and use committed membership for
 * discovery, placement samples, and booking delivery. rebuild a worker's
 * dialer when its committed address changes and keep calls in flight valid.
 * use the configured authority endpoints for shard operations. contact the
 * exact process in a reservation. keep in-process booking operations on the
 * same admission table and policy that serve remote requests.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include "peer_control_node.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace patchbay::transport {

PeerControlNode::PeerControlNode(PeerControlOptions      options,
                                 const PeerTlsMaterial&  tls,
                                 PeerBookingAuthorizer   authorize_booking,
                                 PeerRelayOperations     relays,
                                 PeerAuthorityOperations authority)
    : local(std::move(options.node)),
      replica_incarnation(options.replica.value_or(local.incarnation)),
      membership(options.endpoints),
      voters(options.endpoints),
      admission(local.node_id, local.incarnation, local.session_limit,
                options.reservation_lifetime),
      authorizer(std::move(authorize_booking)),
      service(local, admission,
              {.find_member =
                   [this](const NodeId& node) { return service_member(node); },
               .authorize_booking =
                   [this](PeerBookingOperation operation, const NodeId& node,
                          const NodeIncarnation&       incarnation,
                          const SessionReservationKey& key) {
                       return authorizer(operation, node, incarnation, key);
                   },
               .local_is_current =
                   [this] { return current(local.node_id, local.incarnation); },
               .relays    = std::move(relays),
               .authority = voter_policy(std::move(authority))},
              replica_incarnation),
      dialer_credentials(make_peer_tls_credentials(tls).dialer),
      rpc_timeout(options.rpc_timeout) {
    if (!membership.find(local.node_id) || !authorizer ||
        options.rpc_timeout <= std::chrono::milliseconds::zero( )) {
        throw std::invalid_argument("incomplete peer worker configuration");
    }
    admission.set_draining(true);
    configure_dialers(options.endpoints);
    listener =
        std::make_unique<PeerControlListener>(options.listener, service, tls);
}

void PeerControlNode::configure_dialers(
    std::span<const PeerEndpoint> endpoints) {
    for (const auto& endpoint : endpoints) {
        if (endpoint.node == local.node_id) {
            continue;
        }
        auto dialer = make_dialer(endpoint);
        authority_dialers.emplace(endpoint.node, dialer);
        worker_dialers.emplace(endpoint.node,
                               WorkerDialer{.address = endpoint.address,
                                            .client  = std::move(dialer)});
    }
}

std::optional<PeerControlMember> PeerControlNode::service_member(
    const NodeId& node) const {
    return accepted_member(membership, node);
}

std::optional<PeerControlMember> PeerControlNode::accepted_member(
    const PeerMembership& roster, const NodeId& node) {
    const auto MEMBER = roster.find(node);
    if (!MEMBER) {
        return std::nullopt;
    }
    return PeerControlMember{
        .certificate_dns = MEMBER->endpoint.certificate_dns,
        .current_incarnation =
            MEMBER->worker && MEMBER->worker->state != PeerWorkerState::LEFT
                ? std::optional{MEMBER->worker->incarnation}
                : std::nullopt,
    };
}

PeerAuthorityOperations PeerControlNode::voter_policy(
    PeerAuthorityOperations authority) {
    authority.find_voter = [this](const NodeId& node) {
        return accepted_member(voters, node);
    };
    authority.local_is_voter = [this] { return local_is_voter( ); };
    return authority;
}

bool PeerControlNode::local_is_voter( ) const {
    const auto LOCAL = accepted_member(voters, local.node_id);
    return LOCAL && LOCAL->current_incarnation == replica_incarnation;
}

bool PeerControlNode::current(const NodeId&          node,
                              const NodeIncarnation& incarnation) const {
    const auto MEMBER = membership.find(node);
    return MEMBER && MEMBER->worker &&
           MEMBER->worker->incarnation == incarnation &&
           MEMBER->worker->state != PeerWorkerState::LEFT;
}

PeerControlNode::Dialer PeerControlNode::make_dialer(
    const PeerEndpoint& endpoint) const {
    const PeerTrust TRUST{.cluster_id      = local.cluster_id,
                          .mode            = local.mode,
                          .node_id         = endpoint.node,
                          .certificate_dns = endpoint.certificate_dns};
    return std::make_shared<const PeerControlClient>(
        endpoint.address, local, TRUST, dialer_credentials, rpc_timeout,
        replica_incarnation);
}

PeerControlNode::Dialer PeerControlNode::authority_dialer(
    const NodeId& node) const {
    const auto POSITION = authority_dialers.find(node);
    return POSITION != authority_dialers.end( ) ? POSITION->second : nullptr;
}

PeerControlNode::Dialer PeerControlNode::worker_dialer(
    const NodeId& node) const {
    const std::scoped_lock LOCK(dialer_mutex);
    const auto             MEMBER = membership.find(node);
    if (!MEMBER || node == local.node_id) {
        return nullptr;
    }
    const auto CACHED = worker_dialers.find(node);
    if (CACHED != worker_dialers.end( ) &&
        CACHED->second.address == MEMBER->endpoint.address) {
        return CACHED->second.client;
    }
    auto dialer = make_dialer(MEMBER->endpoint);
    worker_dialers.insert_or_assign(
        node,
        WorkerDialer{.address = MEMBER->endpoint.address, .client = dialer});
    return dialer;
}

std::optional<NodeIncarnation> PeerControlNode::discover(
    const NodeId& node) const {
    if (node == local.node_id) {
        return local.incarnation;
    }
    const auto DIALER = worker_dialer(node);
    return DIALER != nullptr ? DIALER->hello( ) : std::nullopt;
}

CoreStatus PeerControlNode::apply_worker(const NodeId& node,
                                         PeerWorker    worker) {
    if (node != local.node_id) {
        return membership.apply(node, std::move(worker));
    }
    const std::scoped_lock LOCK(local_updates);
    const bool             OPEN = worker.incarnation == local.incarnation &&
                      worker.state == PeerWorkerState::ACTIVE;
    const auto STATUS = membership.apply(node, std::move(worker));
    if (STATUS == CoreStatus::APPLIED) {
        admission.set_draining(!OPEN);
    }
    return STATUS;
}

std::vector<NodeId> PeerControlNode::active_workers( ) const {
    std::vector<NodeId> result;
    for (const auto& [endpoint, worker] : membership.active_workers( )) {
        result.push_back(endpoint.node);
    }
    return result;
}

std::vector<SessionBookingCandidate> PeerControlNode::session_candidates(
    std::optional<std::span<const NodeId>> eligible) {
    std::vector<SessionBookingCandidate> result;
    if (!current(local.node_id, local.incarnation)) {
        return result;
    }
    for (const auto& [endpoint, worker] : membership.active_workers( )) {
        const auto& node        = endpoint.node;
        const auto& incarnation = worker.incarnation;
        if (eligible &&
            std::ranges::find(*eligible, node) == eligible->end( )) {
            continue;
        }
        std::optional<PeerSessionLoad> load;
        if (node == local.node_id) {
            if (incarnation == local.incarnation) {
                load = PeerSessionLoad{.limit = local.session_limit,
                                       .load  = admission.load( )};
            }
        } else if (const auto DIALER = worker_dialer(node)) {
            load = DIALER->read_load(incarnation);
        }
        const auto CURRENT = membership.find(node);
        if (load && CURRENT && CURRENT->worker == worker &&
            CURRENT->endpoint.address == endpoint.address) {
            result.push_back({
                .placement   = {.node_id       = node,
                                .load          = load->load,
                                .session_limit = load->limit},
                .incarnation = incarnation,
            });
        }
    }
    return result;
}

std::optional<SessionBookingReserveEndpoint> PeerControlNode::booking_endpoint(
    const SessionReservationKey& key) {
    if (!current(local.node_id, local.incarnation) ||
        !current(key.serving_node_id, key.serving_incarnation)) {
        return std::nullopt;
    }
    return SessionBookingReserveEndpoint{
        .node_id     = key.serving_node_id,
        .incarnation = key.serving_incarnation,
        .reserve     = [this, key](const SessionReservationKey& reservation)
            -> std::optional<SessionBookingReply> {
            if (reservation != key ||
                !current(local.node_id, local.incarnation) ||
                !current(reservation.serving_node_id,
                         reservation.serving_incarnation)) {
                return std::nullopt;
            }
            if (reservation.serving_node_id != local.node_id) {
                const auto DIALER = worker_dialer(reservation.serving_node_id);
                return DIALER != nullptr ? DIALER->reserve(reservation)
                                         : std::nullopt;
            }
            if (authorizer(PeerBookingOperation::RESERVE, local.node_id,
                           local.incarnation,
                           reservation) != PeerBookingAccess::ALLOWED) {
                return std::nullopt;
            }
            return SessionBookingReply{reservation,
                                       admission.reserve(reservation)};
        },
    };
}

SessionBookingInspection PeerControlNode::local_observation(
    const SessionReservationKey& key) {
    const auto RESULT = admission.inspect(key);
    return {
        .authenticated_node_id     = local.node_id,
        .authenticated_incarnation = local.incarnation,
        .reply = RESULT ? std::optional{SessionBookingReply{key, *RESULT}}
                        : std::nullopt,
    };
}

SessionBookingInspection PeerControlNode::inspect(
    const SessionReservationKey& key) {
    if (!current(local.node_id, local.incarnation) ||
        !current(key.serving_node_id, key.serving_incarnation)) {
        return { };
    }
    if (key.serving_node_id != local.node_id) {
        const auto DIALER = worker_dialer(key.serving_node_id);
        return DIALER != nullptr ? DIALER->inspect(key)
                                 : SessionBookingInspection{ };
    }
    if (authorizer(PeerBookingOperation::INSPECT, local.node_id,
                   local.incarnation, key) != PeerBookingAccess::ALLOWED) {
        return { };
    }
    return local_observation(key);
}

SessionBookingInspection PeerControlNode::cancel(
    const SessionReservationKey& key) {
    if (!current(local.node_id, local.incarnation) ||
        !current(key.serving_node_id, key.serving_incarnation)) {
        return { };
    }
    if (key.serving_node_id != local.node_id) {
        const auto DIALER = worker_dialer(key.serving_node_id);
        return DIALER != nullptr ? DIALER->cancel(key)
                                 : SessionBookingInspection{ };
    }
    if (authorizer(PeerBookingOperation::CANCEL, local.node_id,
                   local.incarnation, key) != PeerBookingAccess::ALLOWED) {
        return { };
    }
    static_cast<void>(admission.try_cancel(key));
    return local_observation(key);
}

PeerRelayResult PeerControlNode::relay(const PeerFeedKey&     key,
                                       const PeerRelaySink&   sink,
                                       const std::stop_token& stop) const {
    const auto& owner = key.stream.assignment;
    if (!sink || !current(local.node_id, local.incarnation) ||
        !current(owner.owner_id, owner.owner_incarnation)) {
        return PeerRelayResult::UNAVAILABLE;
    }
    const auto DIALER = worker_dialer(owner.owner_id);
    if (DIALER == nullptr) {
        return PeerRelayResult::UNAVAILABLE;
    }
    return DIALER->relay(
        key,
        [&](std::string_view chunk) {
            return current(local.node_id, local.incarnation) &&
                   current(owner.owner_id, owner.owner_incarnation) &&
                   sink(chunk);
        },
        stop);
}

std::optional<v1::RaftExchangeReply> PeerControlNode::exchange(
    const NodeId& peer, v1::RaftExchange request,
    std::chrono::milliseconds deadline) const {
    const auto DIALER = authority_dialer(peer);
    const auto MEMBER = accepted_member(voters, peer);
    if (DIALER == nullptr || !MEMBER || !MEMBER->current_incarnation ||
        !local_is_voter( )) {
        return std::nullopt;
    }
    return DIALER->exchange(*MEMBER->current_incarnation, std::move(request),
                            deadline);
}

std::optional<v1::BookingCommandResult> PeerControlNode::submit(
    const NodeId& peer, std::uint64_t shard,
    const v1::BookingCommand& command) const {
    const auto  DIALER = authority_dialer(peer);
    const auto  MEMBER = accepted_member(voters, peer);
    const auto& worker = command.worker( );
    if (DIALER == nullptr || !MEMBER || !MEMBER->current_incarnation ||
        (!worker.has_join( ) && !worker.has_read_after( ) &&
         !current(local.node_id, local.incarnation))) {
        return std::nullopt;
    }
    return DIALER->submit(*MEMBER->current_incarnation, shard, command);
}

}  // namespace patchbay::transport
