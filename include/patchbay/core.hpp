/*
 * define the in-memory core used by hosts to coordinate nodes, sources,
 * streams, and client sessions. expose lifecycle decisions and routes by
 * identity and revision. the host supplies authorized session identities,
 * verified node identities, and observations from its upstream adapter.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_CORE_HPP
#define PATCHBAY_CORE_HPP

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <patchbay/client_admission.hpp>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_acquisition.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/stream_instance.hpp>
#include <patchbay/subscription.hpp>
#include <patchbay/upstream_attempt.hpp>
#include <patchbay/upstream_observation.hpp>
#include <span>
#include <string>
#include <vector>

namespace patchbay {

enum class CoordinationMode : std::uint8_t { COORDINATOR, PEER };

struct CoreOptions {
    static constexpr auto DEFAULT_RESERVATION_LIFETIME =
        std::chrono::seconds{30};

    std::string                         cluster_id;
    CoordinationMode                    mode = CoordinationMode::COORDINATOR;
    std::chrono::steady_clock::duration reservation_lifetime =
        DEFAULT_RESERVATION_LIFETIME;
};

struct NodeRegistration {
    std::string      cluster_id;
    CoordinationMode mode = CoordinationMode::COORDINATOR;
    NodeId           node_id;
    NodeIncarnation  incarnation;
    std::size_t      session_limit = 0;
};

struct NodeSnapshot {
    bool        draining             = false;
    std::size_t assigned_sources     = 0;
    std::size_t active_sessions      = 0;
    std::size_t pending_reservations = 0;
};

enum class CoreStatus : std::uint8_t {
    UNAVAILABLE,
    APPLIED,
    UNCHANGED,
    INVALID,
    CONFLICT,
    STALE_REVISION,
    BUSY,
    REVISION_EXHAUSTED,
    OUTCOME_UNKNOWN,
};

struct CoreUpdate {
    CoreStatus    status   = CoreStatus::UNAVAILABLE;
    std::uint64_t revision = 0;
};

struct SourceSnapshot {
    std::uint64_t revision = 0;
    // nonsecret catalog reference supplied by the host
    std::string                        definition;
    std::optional<SourceAssignment>    assignment      = std::nullopt;
    std::optional<UpstreamAttempt>     attempt         = std::nullopt;
    std::optional<UpstreamObservation> observation     = std::nullopt;
    bool                               retiring        = false;
    bool                               removed         = false;
    bool                               removal_pending = false;
};

struct SourceDirectoryEntry {
    SourceId       id;
    SourceSnapshot source;
};

struct SourceDirectorySnapshot {
    std::uint64_t                     cursor = 0;
    std::vector<SourceDirectoryEntry> entries;
};

struct AttemptAuthorization {
    CoreUpdate                     update;
    std::optional<UpstreamAttempt> attempt = std::nullopt;
};

struct SubscriptionTarget {
    SourceId          source_id;
    RepresentationKey representation;

    auto operator<=>(const SubscriptionTarget&) const = default;
};

enum class SubscriptionRouteKind : std::uint8_t { UNAVAILABLE, LOCAL, REMOTE };

struct SubscriptionRoute {
    SubscriptionTarget            target;
    SubscriptionRouteKind         kind   = SubscriptionRouteKind::UNAVAILABLE;
    std::optional<StreamInstance> stream = std::nullopt;
};

struct SubscriptionSnapshot {
    std::uint64_t                  revision = 0;
    std::vector<SubscriptionRoute> routes;
};

struct PeerRelayDemand {
    StreamInstance    stream;
    RepresentationKey representation;
    std::size_t       subscribers = 0;
};

/* coordinate one cluster in memory using the host's verified identities. */
class InMemoryCore {
public:
    explicit InMemoryCore(CoreOptions options);
    ~InMemoryCore( );

    InMemoryCore(const InMemoryCore&)            = delete;
    InMemoryCore& operator=(const InMemoryCore&) = delete;
    InMemoryCore(InMemoryCore&&)                 = delete;
    InMemoryCore& operator=(InMemoryCore&&)      = delete;

    [[nodiscard]] CoreStatus join_node(const NodeRegistration& registration);
    [[nodiscard]] CoreStatus drain_node(const NodeId&          node,
                                        const NodeIncarnation& incarnation);
    [[nodiscard]] CoreStatus leave_node(const NodeId&          node,
                                        const NodeIncarnation& incarnation);
    [[nodiscard]] std::optional<NodeSnapshot> read_node(
        const NodeId& node, const NodeIncarnation& incarnation) const;

    /* use one binding for each independently placeable host session. */
    [[nodiscard]] std::unique_ptr<ClientSessionAdmission> client_admission(
        const NodeId& node, const NodeIncarnation& incarnation);

    /* the definition is a nonsecret host catalog reference exposed in reads.
     * keep endpoint configuration and credentials in the host. */
    [[nodiscard]] CoreUpdate register_source(
        const SourceId& id, std::string definition,
        std::optional<std::uint64_t> tombstone_revision = std::nullopt);
    [[nodiscard]] std::optional<SourceSnapshot> read_source(
        const SourceId& id) const;
    [[nodiscard]] CoreUpdate update_source(const SourceId& id,
                                           std::uint64_t   expected_revision,
                                           std::string     definition);
    /* withdraw the route immediately. an outstanding attempt enters retirement
     * and the core completes removal when it records confirmed inactivity. */
    [[nodiscard]] CoreUpdate remove_source(const SourceId& id,
                                           std::uint64_t   expected_revision);

    /*
     * omit the cursor for a complete snapshot. with a cursor from this core,
     * return each changed source's latest record, including removals. a
     * cursor ahead of this core requires a fresh snapshot.
     */
    [[nodiscard]] std::optional<SourceDirectorySnapshot> read_source_directory(
        std::optional<std::uint64_t> after = std::nullopt) const;

    /* choose among the host-approved nodes using assigned source counts. */
    [[nodiscard]] CoreUpdate place_source(
        const SourceId& id, std::uint64_t expected_revision,
        std::span<const NodeId> eligible_nodes);

    /* an authorized attempt id identifies one physical open across retries. */
    [[nodiscard]] AttemptAuthorization authorize_attempt(
        const SourceId& id, std::uint64_t expected_revision,
        UpstreamAttemptId attempt_id);

    /* call the host adapter only for the current attempt at this process.
     * pass the returned observation directly to record_observation. */
    [[nodiscard]] std::optional<UpstreamObservation>
    dispatch_source_acquisition(SourceAcquisitionAdapter& adapter,
                                const NodeId&             node,
                                const NodeIncarnation&    incarnation,
                                const UpstreamAttempt&    attempt) const;

    /* retire the exact attempt before replacing its owner. */
    [[nodiscard]] CoreUpdate begin_retirement(const UpstreamAttempt& attempt,
                                              std::uint64_t expected_revision);
    [[nodiscard]] std::optional<UpstreamObservation> dispatch_source_retirement(
        SourceAcquisitionAdapter& adapter, const NodeId& node,
        const NodeIncarnation& incarnation,
        const UpstreamAttempt& attempt) const;
    [[nodiscard]] std::optional<UpstreamObservation> inspect_source_attempt(
        SourceAcquisitionAdapter& adapter, const NodeId& node,
        const NodeIncarnation& incarnation,
        const UpstreamAttempt& attempt) const;
    [[nodiscard]] CoreUpdate record_observation(
        const UpstreamObservation& observation);

    /* for independent host observations, capture the source revision before
     * observing. never resubmit an earlier observation with a newer revision.
     */
    [[nodiscard]] CoreUpdate record_observation(
        const UpstreamObservation& observation,
        std::uint64_t              expected_revision);

    /* pass the complete desired set after the host authorizes every target. */
    [[nodiscard]] CoreUpdate set_subscriptions(
        const SessionAdmissionTicket& ticket, std::uint64_t expected_revision,
        std::span<const SubscriptionTarget> desired);
    [[nodiscard]] std::optional<SubscriptionSnapshot> read_subscriptions(
        const SessionAdmissionTicket& ticket) const;

    /* looking up a route does not authorize a subscription. */
    [[nodiscard]] SubscriptionRoute resolve_route(
        const NodeId& node, const NodeIncarnation& incarnation,
        const SubscriptionTarget& target) const;

    /* group the current remote streams needed by this receiving process. */
    [[nodiscard]] std::vector<PeerRelayDemand> read_peer_demand(
        const NodeId& node, const NodeIncarnation& incarnation) const;

    /* pass the node and process verified for the requesting peer. */
    [[nodiscard]] bool peer_relay_allowed(
        const NodeId& peer, const NodeIncarnation& incarnation,
        const StreamInstance&    stream,
        const RepresentationKey& representation) const;

private:
    friend class SourceAuthorityState;
    struct State;
    std::shared_ptr<State> state;
};

}  // namespace patchbay

#endif
