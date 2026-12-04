/*
 * apply node lifecycle and subscription changes in the in-memory core.
 * aggregate source and session counts for a verified node process. resolve
 * subscriptions against the current ready stream while the connection and
 * source records are held at one consistent point.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <patchbay/core.hpp>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

#include "core_state.hpp"
#include "session_admission.hpp"
#include "source_route.hpp"

namespace patchbay {

InMemoryCore::InMemoryCore(CoreOptions options) {
    if (options.cluster_id.empty( ) ||
        (options.mode != CoordinationMode::COORDINATOR &&
         options.mode != CoordinationMode::PEER) ||
        options.reservation_lifetime <=
            std::chrono::steady_clock::duration::zero( )) {
        throw std::invalid_argument("invalid in-memory core configuration");
    }
    state = std::make_shared<State>(std::move(options));
}

InMemoryCore::~InMemoryCore( ) = default;

CoreStatus InMemoryCore::join_node(const NodeRegistration& registration) {
    if (registration.cluster_id != state->options.cluster_id ||
        registration.mode != state->options.mode ||
        registration.node_id.value.empty( ) ||
        registration.incarnation.value.empty( )) {
        return CoreStatus::INVALID;
    }

    const std::scoped_lock LOCK(state->mutex);
    const auto             CURRENT = state->members.find(registration.node_id);
    if (CURRENT != state->members.end( )) {
        const auto& existing = CURRENT->second.registration;
        return existing.incarnation == registration.incarnation &&
                       existing.session_limit == registration.session_limit
                   ? CoreStatus::UNCHANGED
                   : CoreStatus::CONFLICT;
    }
    if (state->retired_nodes.contains(
            {registration.node_id, registration.incarnation.value})) {
        return CoreStatus::CONFLICT;
    }
    state->members.emplace(
        registration.node_id,
        State::Member{
            .registration = registration,
            .admission    = std::make_shared<SessionAdmission>(
                registration.node_id, registration.incarnation,
                registration.session_limit,
                state->options.reservation_lifetime),
        });
    return CoreStatus::APPLIED;
}

CoreStatus InMemoryCore::drain_node(const NodeId&          node,
                                    const NodeIncarnation& incarnation) {
    const std::scoped_lock LOCK(state->mutex);
    auto*                  member = state->find_node(node, incarnation);
    if (member == nullptr) {
        return CoreStatus::UNAVAILABLE;
    }
    return std::exchange(member->draining, true) ? CoreStatus::UNCHANGED
                                                 : CoreStatus::APPLIED;
}

CoreStatus InMemoryCore::leave_node(const NodeId&          node,
                                    const NodeIncarnation& incarnation) {
    const std::scoped_lock LOCK(state->mutex);
    const auto*            member = state->find_node(node, incarnation);
    if (member == nullptr) {
        return CoreStatus::UNAVAILABLE;
    }
    if (!member->draining || member->admission->load( ).total( ) != 0 ||
        state->source_count(member->registration) != 0) {
        return CoreStatus::BUSY;
    }
    state->retired_nodes.emplace(std::make_pair(node, incarnation.value),
                                 member->admission);
    state->members.erase(node);
    return CoreStatus::APPLIED;
}

std::optional<NodeSnapshot> InMemoryCore::read_node(
    const NodeId& node, const NodeIncarnation& incarnation) const {
    const std::scoped_lock LOCK(state->mutex);
    const auto*            member = state->find_node(node, incarnation);
    if (member == nullptr) {
        return std::nullopt;
    }
    const auto LOAD = member->admission->load( );
    return NodeSnapshot{
        .draining             = member->draining,
        .assigned_sources     = state->source_count(member->registration),
        .active_sessions      = LOAD.active_sessions,
        .pending_reservations = LOAD.pending_reservations,
    };
}

CoreUpdate InMemoryCore::set_subscriptions(
    const SessionAdmissionTicket& ticket, std::uint64_t expected_revision,
    std::span<const SubscriptionTarget> desired) {
    std::vector<SubscriptionTarget> update(desired.begin( ), desired.end( ));
    if (std::ranges::any_of(update, [](const SubscriptionTarget& target) {
            return target.source_id.value.empty( );
        })) {
        return core_update(CoreStatus::INVALID);
    }
    std::ranges::sort(update);
    update.erase(std::unique(update.begin( ), update.end( )), update.end( ));

    const std::scoped_lock LOCK(state->mutex);
    auto*                  connection = state->find_connection(ticket);
    if (connection == nullptr) {
        return core_update(CoreStatus::UNAVAILABLE);
    }
    if (connection->revision != expected_revision) {
        return core_update(CoreStatus::STALE_REVISION, connection->revision);
    }
    if (connection->desired == update) {
        return core_update(CoreStatus::UNCHANGED, connection->revision);
    }
    if (connection->revision == State::MAX_REVISION) {
        return core_update(CoreStatus::REVISION_EXHAUSTED,
                           connection->revision);
    }
    connection->desired = std::move(update);
    return core_update(CoreStatus::APPLIED, ++connection->revision);
}

std::optional<SubscriptionSnapshot> InMemoryCore::read_subscriptions(
    const SessionAdmissionTicket& ticket) const {
    const std::scoped_lock LOCK(state->mutex);
    const auto*            connection = state->find_connection(ticket);
    if (connection == nullptr) {
        return std::nullopt;
    }
    SubscriptionSnapshot snapshot{.revision = connection->revision,
                                  .routes   = {}};
    snapshot.routes.reserve(connection->desired.size( ));
    for (const auto& target : connection->desired) {
        snapshot.routes.push_back(state->route_for(
            ticket.serving_node_id, ticket.serving_incarnation, target));
    }
    return snapshot;
}

SubscriptionRoute InMemoryCore::resolve_route(
    const NodeId& node, const NodeIncarnation& incarnation,
    const SubscriptionTarget& target) const {
    const std::scoped_lock LOCK(state->mutex);
    if (state->find_node(node, incarnation) == nullptr) {
        return {.target = target};
    }
    return state->route_for(node, incarnation, target);
}

SubscriptionRoute InMemoryCore::State::route_for(
    const NodeId& node, const NodeIncarnation& incarnation,
    const SubscriptionTarget& target) const {
    const auto SOURCE = sources.find(target.source_id);
    if (SOURCE == sources.end( ) || SOURCE->second.snapshot.retiring ||
        SOURCE->second.snapshot.removed) {
        return {.target = target, .stream = std::nullopt};
    }
    const auto& source = SOURCE->second.snapshot;
    auto        ready  = resolve_source_route(node, incarnation, source.attempt,
                                              source.observation);
    if (!ready.has_value( )) {
        return {.target = target, .stream = std::nullopt};
    }
    return {
        .target = target,
        .kind   = ready->kind == SourceRouteKind::LOCAL
                      ? SubscriptionRouteKind::LOCAL
                      : SubscriptionRouteKind::REMOTE,
        .stream = std::move(ready->stream),
    };
}

std::vector<PeerRelayDemand> InMemoryCore::read_peer_demand(
    const NodeId& node, const NodeIncarnation& incarnation) const {
    const std::scoped_lock                        LOCK(state->mutex);
    std::map<SubscriptionTarget, PeerRelayDemand> grouped;
    for (const auto& entry : state->connections) {
        const auto& connection = entry.second;
        if (connection.ticket.serving_node_id != node ||
            connection.ticket.serving_incarnation != incarnation) {
            continue;
        }
        for (const auto& target : connection.desired) {
            auto route = state->route_for(node, incarnation, target);
            if (route.kind != SubscriptionRouteKind::REMOTE ||
                !route.stream.has_value( )) {
                continue;
            }
            auto position =
                grouped
                    .try_emplace(target,
                                 PeerRelayDemand{
                                     .stream         = std::move(*route.stream),
                                     .representation = target.representation})
                    .first;
            ++position->second.subscribers;
        }
    }
    std::vector<PeerRelayDemand> demand;
    demand.reserve(grouped.size( ));
    for (auto& entry : grouped) {
        demand.push_back(std::move(entry.second));
    }
    return demand;
}

bool InMemoryCore::peer_relay_allowed(
    const NodeId& peer, const NodeIncarnation& incarnation,
    const StreamInstance&    stream,
    const RepresentationKey& representation) const {
    return std::ranges::any_of(read_peer_demand(peer, incarnation),
                               [&](const PeerRelayDemand& demand) {
                                   return demand.stream == stream &&
                                          demand.representation ==
                                              representation;
                               });
}

}  // namespace patchbay
