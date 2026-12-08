/*
 * expose the networked patchbay runtime to a host. configure worker and
 * authority endpoints, drive source and session operations, and receive
 * opaque relay chunks for locally bound sessions. the host supplies its
 * source adapter, media reader, authorization decisions, and tls identity.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_CLUSTER_HPP
#define PATCHBAY_CLUSTER_HPP

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <patchbay/core.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace patchbay {

struct ClusterEndpoint {
    NodeId      node;
    std::string address;
    std::string certificate_dns;
    // keep the replica identity across restarts of its durable authority.
    std::optional<NodeIncarnation> voter_incarnation = std::nullopt;
};

struct ClusterSeed {
    NodeId      node;
    std::string address;
    std::string certificate_dns;
};

struct ClusterWorkerEnrollment {
    ClusterEndpoint endpoint;
    std::uint64_t   revision = 0;
};

struct ClusterVoter {
    NodeId       node;
    std::int32_t id      = 0;
    bool         standby = false;
};

struct ClusterAuthorityMember {
    NodeId node;
    bool   voting = false;
};

struct ClusterAuthority {
    std::uint64_t                       configuration_index = 0;
    std::vector<ClusterAuthorityMember> members;
};

enum class ClusterStorage : std::uint8_t { CREATE, REOPEN };

struct ClusterOptions {
    NodeRegistration                       local;
    std::string                            listener;
    std::vector<ClusterEndpoint>           endpoints;
    std::vector<std::vector<ClusterVoter>> shards;
    std::filesystem::path                  storage_directory;
    ClusterStorage                         storage = ClusterStorage::REOPEN;
    std::chrono::steady_clock::duration    reservation_lifetime =
        CoreOptions::DEFAULT_RESERVATION_LIFETIME;
    std::chrono::milliseconds rpc_timeout        = std::chrono::seconds(2);
    std::size_t               relay_queue_chunks = 32;
    // enrolled workers can supply seeds in place of endpoints and shards.
    std::vector<ClusterSeed> seeds;
};

/* the three strings contain pem data. */
struct ClusterTls {
    std::string trusted_roots;
    std::string private_key;
    std::string certificate_chain;
};

struct ClusterRelayRequest {
    StreamInstance    stream;
    RepresentationKey representation;
    NodeId            receiver;
    NodeIncarnation   receiver_incarnation;
};

using ClusterRelayCancelled = std::function<bool( )>;

class ClusterRelayReader {
public:
    ClusterRelayReader(const ClusterRelayReader&)            = delete;
    ClusterRelayReader& operator=(const ClusterRelayReader&) = delete;
    ClusterRelayReader(ClusterRelayReader&&)                 = delete;
    ClusterRelayReader& operator=(ClusterRelayReader&&)      = delete;
    virtual ~ClusterRelayReader( )                           = default;
    /* return no chunk at end. a blocked read must observe cancellation. */
    [[nodiscard]] virtual std::optional<std::string> next(
        const ClusterRelayCancelled& cancelled) = 0;

protected:
    ClusterRelayReader( ) = default;
};

struct ClusterRelayHost {
    std::function<bool(const ClusterRelayRequest&)> allowed;
    std::function<std::unique_ptr<ClusterRelayReader>(
        const ClusterRelayRequest&)>
        open;
};

enum class ClusterRelayState : std::uint8_t {
    RECEIVING,
    ENDED,
    UNAVAILABLE,
    OVERRUN,
    CLOSED
};

struct ClusterRelayRead {
    std::shared_ptr<const std::string> chunk;
    ClusterRelayState                  state = ClusterRelayState::RECEIVING;
};

class ClusterRelaySubscription {
public:
    ClusterRelaySubscription(const ClusterRelaySubscription&) = delete;
    ClusterRelaySubscription& operator=(const ClusterRelaySubscription&) =
        delete;
    ClusterRelaySubscription(ClusterRelaySubscription&&)            = delete;
    ClusterRelaySubscription& operator=(ClusterRelaySubscription&&) = delete;
    virtual ~ClusterRelaySubscription( )                            = default;
    [[nodiscard]] virtual ClusterRelayRead read(
        std::chrono::steady_clock::duration wait) = 0;
    virtual void close( )                         = 0;

protected:
    ClusterRelaySubscription( ) = default;
};

struct ClusterSourceCursor {
    std::string                cluster_id;
    std::vector<std::uint64_t> shards;
};

struct ClusterSourceDirectory {
    ClusterSourceCursor               cursor;
    std::vector<SourceDirectoryEntry> entries;
};

struct ClusterSourceOwner {
    NodeId          node;
    NodeIncarnation incarnation;
};

struct ClusterSourcePlacement {
    SourceId           id;
    std::uint64_t      revision = 0;
    ClusterSourceOwner owner;
};

using ClusterSourceEligibility =
    std::function<std::vector<NodeId>(const SourceId&)>;

enum class ClusterSourceOperation : std::uint8_t { ACQUIRE, RETIRE, INSPECT };

/* construct one runtime per process and keep it alive until its handles close.
 */
class ClusterCore {
public:
    ClusterCore(const ClusterOptions& options, const ClusterTls& tls,
                ClusterRelayHost relays = { });
    ~ClusterCore( );
    ClusterCore(const ClusterCore&)            = delete;
    ClusterCore& operator=(const ClusterCore&) = delete;
    ClusterCore(ClusterCore&&)                 = delete;
    ClusterCore& operator=(ClusterCore&&)      = delete;

    [[nodiscard]] int        port( ) const;
    [[nodiscard]] CoreStatus join_node( );
    [[nodiscard]] CoreStatus drain_node( );
    [[nodiscard]] CoreStatus leave_node( );
    /* enroll on the shard zero leader. zero creates the first endpoint. */
    [[nodiscard]] CoreUpdate enroll_worker(const ClusterEndpoint& endpoint,
                                           std::uint64_t expected_revision);
    [[nodiscard]] std::optional<ClusterWorkerEnrollment> read_worker_enrollment(
        const NodeId& node) const;
    /* the shard zero leader records the host's confirmation of process exit. */
    [[nodiscard]] CoreStatus retire_failed_worker(const NodeId&          node,
                                                  const NodeIncarnation& failed,
                                                  std::string_view evidence);
    /* call on the shard's leader. busy means a change is still in progress. */
    [[nodiscard]] std::optional<ClusterAuthority> read_local_authority(
        std::size_t shard) const;
    [[nodiscard]] CoreStatus add_voter(std::size_t   shard,
                                       const NodeId& standby);
    [[nodiscard]] CoreStatus remove_voter(std::size_t   shard,
                                          const NodeId& member);
    [[nodiscard]] CoreStatus transfer_leadership(std::size_t   shard,
                                                 const NodeId& successor);
    [[nodiscard]] std::optional<NodeSnapshot> read_local_node( ) const;
    [[nodiscard]] std::unique_ptr<ClientSessionAdmission> client_admission( );

    /* retry a mutation with the same request id and the same arguments. */
    [[nodiscard]] CoreUpdate register_source(
        const SourceId& id, std::string_view request_id, std::string definition,
        std::optional<std::uint64_t> tombstone_revision = std::nullopt);
    [[nodiscard]] std::optional<SourceSnapshot> read_source(
        const SourceId& id) const;
    [[nodiscard]] CoreUpdate update_source(const SourceId&  id,
                                           std::string_view request_id,
                                           std::uint64_t    expected_revision,
                                           std::string      definition);
    [[nodiscard]] CoreUpdate remove_source(const SourceId&  id,
                                           std::string_view request_id,
                                           std::uint64_t    expected_revision);
    /* a cursor tracks each shard independently. */
    [[nodiscard]] std::optional<ClusterSourceDirectory> read_source_directory(
        const std::optional<ClusterSourceCursor>& after = std::nullopt) const;

    /* choose by sampled source counts. retain the selected process on retry. */
    [[nodiscard]] std::optional<ClusterSourceOwner> choose_source_owner(
        const SourceId& id, std::span<const NodeId> eligible) const;
    /* rebalance from sampled state. apply each proposal against its revision.
     */
    [[nodiscard]] std::optional<std::vector<ClusterSourcePlacement>>
    plan_source_placements(const ClusterSourceEligibility& eligible,
                           std::size_t                     limit) const;
    [[nodiscard]] CoreUpdate           assign_source(const SourceId&  id,
                                                     std::string_view request_id,
                                                     std::uint64_t    expected_revision,
                                                     const ClusterSourceOwner& owner);
    [[nodiscard]] AttemptAuthorization authorize_attempt(
        const SourceId& id, std::string_view request_id,
        std::uint64_t expected_revision, const UpstreamAttemptId& attempt_id);
    [[nodiscard]] CoreUpdate begin_retirement(const UpstreamAttempt& attempt,
                                              std::string_view       request_id,
                                              std::uint64_t expected_revision);
    /* retain the observation's source revision when recording it. */
    [[nodiscard]] std::optional<UpstreamObservation> dispatch_source(
        SourceAcquisitionAdapter& adapter, ClusterSourceOperation operation,
        const UpstreamAttempt& attempt, std::string_view request_id,
        std::uint64_t expected_revision);
    [[nodiscard]] CoreUpdate record_observation(
        const UpstreamObservation& observation, std::string_view request_id,
        std::uint64_t expected_revision);

    /* pass the complete set of targets already authorized by the host. */
    [[nodiscard]] CoreUpdate set_subscriptions(
        const SessionAdmissionTicket& ticket, std::uint64_t expected_revision,
        std::span<const SubscriptionTarget> desired);
    [[nodiscard]] std::optional<SubscriptionSnapshot> read_subscriptions(
        const SessionAdmissionTicket& ticket) const;
    [[nodiscard]] SubscriptionRoute resolve_route(
        const SubscriptionTarget& target) const;
    [[nodiscard]] std::vector<PeerRelayDemand> read_peer_demand( ) const;
    [[nodiscard]] std::unique_ptr<ClusterRelaySubscription> subscribe_relay(
        const SessionAdmissionTicket& ticket, const SubscriptionTarget& target);

private:
    struct State;
    std::unique_ptr<State> state;
};

}  // namespace patchbay

#endif
