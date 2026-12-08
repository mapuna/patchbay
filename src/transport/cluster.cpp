/*
 * connect the public cluster operations to the worker directory, shard
 * authority, local destination, and relay pool. check the live destination
 * before applying local subscriptions and drive upstream operations only
 * on the assigned process after committing their dispatch revision.
 * obtain a worker's startup configuration from a pinned seed when the host
 * supplies seed contacts, and submit operator enrollments to shard zero.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <algorithm>
#include <condition_variable>
#include <limits>
#include <map>
#include <mutex>
#include <patchbay/cluster.hpp>
#include <set>
#include <shared_mutex>
#include <stdexcept>
#include <thread>
#include <utility>

#include "../count_placement.hpp"
#include "../session_ticket.hpp"
#include "../source_acquisition_dispatch.hpp"
#include "../source_route.hpp"
#include "cluster_source_placement.hpp"
#include "peer_raft_node.hpp"
#include "peer_relay_pool.hpp"
#include "source_authority_wire.hpp"
#include "worker_endpoint_wire.hpp"

namespace patchbay {
namespace {

using namespace transport;

[[nodiscard]] PeerEndpoint peer_endpoint(const ClusterEndpoint& endpoint) {
    return {.node            = endpoint.node,
            .address         = endpoint.address,
            .certificate_dns = endpoint.certificate_dns};
}

[[nodiscard]] ClusterEndpoint cluster_endpoint(const v1::WorkerEndpoint& wire) {
    auto endpoint = decode_worker_endpoint(wire);
    return {.node            = std::move(endpoint.node),
            .address         = std::move(endpoint.address),
            .certificate_dns = std::move(endpoint.certificate_dns)};
}

[[nodiscard]] v1::ClusterBootstrapReply bootstrap_configuration(
    const ClusterOptions& options) {
    v1::ClusterBootstrapReply result;
    for (const auto& endpoint : options.endpoints) {
        auto& entry = *result.add_endpoints( );
        *entry.mutable_endpoint( ) =
            encode_worker_endpoint(peer_endpoint(endpoint));
        if (endpoint.voter_incarnation) {
            entry.set_voter_incarnation(endpoint.voter_incarnation->value);
        }
    }
    for (const auto& shard : options.shards) {
        auto& entry = *result.add_shards( );
        for (const auto& voter : shard) {
            auto& replica = *entry.add_replicas( );
            replica.set_node_id(voter.node.value);
            replica.set_voter_id(voter.id);
            replica.set_standby(voter.standby);
        }
    }
    return result;
}

[[nodiscard]] ClusterOptions decode_bootstrap(
    const ClusterOptions& options, const ClusterSeed& seed,
    const v1::ClusterBootstrapReply& reply) {
    auto resolved = options;
    for (const auto& entry : reply.endpoints( )) {
        auto endpoint = cluster_endpoint(entry.endpoint( ));
        if (entry.has_voter_incarnation( )) {
            endpoint.voter_incarnation =
                NodeIncarnation{.value = entry.voter_incarnation( )};
        }
        resolved.endpoints.push_back(std::move(endpoint));
    }
    const auto SEED = std::ranges::find(resolved.endpoints, seed.node,
                                        &ClusterEndpoint::node);
    if (SEED == resolved.endpoints.end( ) ||
        SEED->certificate_dns != seed.certificate_dns) {
        throw std::invalid_argument(
            "seed configuration omits its pinned identity");
    }
    for (const auto& shard : reply.shards( )) {
        auto& group = resolved.shards.emplace_back( );
        for (const auto& replica : shard.replicas( )) {
            if (replica.node_id( ) == options.local.node_id.value) {
                throw std::invalid_argument(
                    "a replica must use configured bootstrap");
            }
            group.push_back({.node    = {.value = replica.node_id( )},
                             .id      = replica.voter_id( ),
                             .standby = replica.standby( )});
        }
    }
    auto       local    = cluster_endpoint(reply.caller_endpoint( ));
    const auto PREVIOUS = std::ranges::find(resolved.endpoints, local.node,
                                            &ClusterEndpoint::node);
    if (PREVIOUS == resolved.endpoints.end( )) {
        resolved.endpoints.push_back(std::move(local));
    } else {
        if (PREVIOUS->voter_incarnation ||
            PREVIOUS->certificate_dns != local.certificate_dns) {
            throw std::invalid_argument(
                "worker bootstrap conflicts with configured identity");
        }
        PREVIOUS->address = std::move(local.address);
    }
    return resolved;
}

[[nodiscard]] ClusterOptions resolve_options(const ClusterOptions& options,
                                             const ClusterTls&     tls) {
    if (options.seeds.empty( )) {
        return options;
    }
    if (!options.endpoints.empty( ) || !options.shards.empty( ) ||
        options.storage == ClusterStorage::CREATE ||
        !options.storage_directory.empty( )) {
        throw std::invalid_argument(
            "worker seeds require worker-only bootstrap options");
    }
    const auto CREDENTIALS =
        make_peer_tls_credentials({.trusted_roots     = tls.trusted_roots,
                                   .private_key       = tls.private_key,
                                   .certificate_chain = tls.certificate_chain})
            .dialer;
    for (const auto& seed : options.seeds) {
        if (seed.node == options.local.node_id) {
            throw std::invalid_argument("worker seed cannot be the local node");
        }
        const PeerControlClient CLIENT(
            seed.address, options.local,
            {.cluster_id      = options.local.cluster_id,
             .mode            = options.local.mode,
             .node_id         = seed.node,
             .certificate_dns = seed.certificate_dns},
            CREDENTIALS, options.rpc_timeout);
        if (const auto REPLY = CLIENT.bootstrap( )) {
            return decode_bootstrap(options, seed, *REPLY);
        }
    }
    throw std::runtime_error("no seed confirmed worker enrollment");
}

[[nodiscard]] PeerRaftOptions configure(const ClusterOptions& options) {
    std::vector<PeerEndpoint> peers;
    peers.reserve(options.endpoints.size( ));
    for (const auto& endpoint : options.endpoints) {
        peers.push_back(peer_endpoint(endpoint));
    }
    std::vector<PeerShardVoters> shards;
    shards.reserve(options.shards.size( ));
    for (const auto& group : options.shards) {
        auto& shard = shards.emplace_back( );
        shard.reserve(group.size( ));
        for (const auto& voter : group) {
            const auto ENDPOINT = std::ranges::find(
                options.endpoints, voter.node, &ClusterEndpoint::node);
            if (ENDPOINT == options.endpoints.end( ) ||
                !ENDPOINT->voter_incarnation ||
                ENDPOINT->voter_incarnation->value.empty( )) {
                throw std::invalid_argument("missing voter incarnation");
            }
            shard.push_back({.node     = voter.node,
                             .voter_id = voter.id,
                             .standby  = voter.standby});
        }
    }
    const auto LOCAL = std::ranges::find(
        options.endpoints, options.local.node_id, &ClusterEndpoint::node);
    return {.node     = options.local,
            .listener = options.listener,
            .peers    = std::move(peers),
            .shards   = std::make_shared<PeerShardMap>(options.local.cluster_id,
                                                       std::move(shards)),
            .storage_directory    = options.storage_directory,
            .storage_mode         = options.storage == ClusterStorage::CREATE
                                        ? RaftStorageMode::CREATE
                                        : RaftStorageMode::REOPEN,
            .reservation_lifetime = options.reservation_lifetime,
            .rpc_timeout          = options.rpc_timeout,
            .replica              = LOCAL != options.endpoints.end( )
                                        ? LOCAL->voter_incarnation
                                        : std::nullopt,
            .bootstrap            = options.seeds.empty( )
                                        ? std::optional{bootstrap_configuration(options)}
                                        : std::nullopt};
}

[[nodiscard]] CoreStatus status(std::uint32_t wire) {
    return wire <= static_cast<std::uint32_t>(CoreStatus::OUTCOME_UNKNOWN)
               ? static_cast<CoreStatus>(wire)
               : CoreStatus::UNAVAILABLE;
}

[[nodiscard]] CoreUpdate source_update(
    const std::optional<v1::SourceCommandResult>& result) {
    return result ? CoreUpdate{.status   = status(result->status( )),
                               .revision = result->revision( )}
                  : CoreUpdate{ };
}

[[nodiscard]] v1::SourceCommand source_command(
    const SourceId& id, std::string_view request = { },
    std::optional<std::uint64_t> revision = std::nullopt) {
    v1::SourceCommand command;
    command.set_source_id(id.value);
    command.set_request_id(request);
    if (revision) {
        command.set_expected_revision(*revision);
    }
    return command;
}

[[nodiscard]] ClusterRelayRequest relay_request(const PeerFeedKey& key) {
    return {.stream               = key.stream,
            .representation       = key.representation_key,
            .receiver             = key.serving_node_id,
            .receiver_incarnation = key.serving_incarnation};
}

class HostRelayReader final : public PeerRelayReader {
public:
    explicit HostRelayReader(std::unique_ptr<ClusterRelayReader> reader)
        : host(std::move(reader)) {}
    [[nodiscard]] std::optional<std::string> next(
        const PeerRelayCancelled& cancelled) override {
        return host->next(cancelled);
    }

private:
    std::unique_ptr<ClusterRelayReader> host;
};

class ReceivingRelay final : public ClusterRelaySubscription {
public:
    ReceivingRelay(std::unique_ptr<PeerRelaySubscription> source,
                   std::function<bool( )>                 current)
        : subscription(std::move(source)), allowed(std::move(current)) {}

    [[nodiscard]] ClusterRelayRead read(
        std::chrono::steady_clock::duration wait) override {
        if (!allowed( )) {
            close( );
            return {.chunk = nullptr, .state = ClusterRelayState::UNAVAILABLE};
        }
        auto result = subscription->read(wait);
        if (result.chunk && !allowed( )) {
            close( );
            return {.chunk = nullptr, .state = ClusterRelayState::UNAVAILABLE};
        }
        using PeerState = PeerRelaySubscriptionState;
        switch (result.state) {
            case PeerState::RECEIVING:
                return {.chunk = std::move(result.chunk),
                        .state = ClusterRelayState::RECEIVING};
            case PeerState::ENDED:
                return {.chunk = nullptr, .state = ClusterRelayState::ENDED};
            case PeerState::UNAVAILABLE:
                return {.chunk = nullptr,
                        .state = ClusterRelayState::UNAVAILABLE};
            case PeerState::OVERRUN:
                return {.chunk = nullptr, .state = ClusterRelayState::OVERRUN};
            case PeerState::CLOSED:
                return {.chunk = nullptr, .state = ClusterRelayState::CLOSED};
        }
        return {.chunk = nullptr, .state = ClusterRelayState::UNAVAILABLE};
    }

    void close( ) override { subscription->close( ); }

private:
    std::unique_ptr<PeerRelaySubscription> subscription;
    std::function<bool( )>                 allowed;
};

}  // namespace

struct ClusterCore::State {
    struct RelayLifetime {
        explicit RelayLifetime(State* owner) : current(owner) {}

        mutable std::shared_mutex mutex;
        State*                    current;
    };

    State(const ClusterOptions& options, const ClusterTls& tls,
          ClusterRelayHost operations)
        : local(options.local),
          shard_count(options.shards.size( )),
          host(std::move(operations)),
          raft(configure(options),
               {.trusted_roots     = tls.trusted_roots,
                .private_key       = tls.private_key,
                .certificate_chain = tls.certificate_chain},
               {.allowed =
                    [this](const PeerFeedKey& key) {
                        return relay_allowed(key);
                    },
                .open = [this](const PeerFeedKey& key)
                    -> std::unique_ptr<PeerRelayReader> {
                    auto reader =
                        host.open ? host.open(relay_request(key)) : nullptr;
                    return reader ? std::make_unique<HostRelayReader>(
                                        std::move(reader))
                                  : nullptr;
                }}),
          feeds(
              [this](const PeerFeedKey& key, const PeerRelaySink& sink,
                     const std::stop_token& stop) {
                  return raft.control( ).relay(key, sink, stop);
              },
              options.relay_queue_chunks),
          relay_lifetime(std::make_shared<RelayLifetime>(this)) {
        for (const auto& endpoint : options.endpoints) {
            if (endpoint.voter_incarnation &&
                raft.control( ).apply_voter(
                    endpoint.node, {.incarnation = *endpoint.voter_incarnation,
                                    .revision    = 1}) != CoreStatus::APPLIED) {
                throw std::invalid_argument(
                    "invalid voter bootstrap configuration");
            }
        }
        membership_poll = std::jthread([this](const std::stop_token& stop) {
            std::condition_variable_any timer;
            std::mutex                  mutex;
            std::unique_lock            lock(mutex);
            while (!stop.stop_requested( )) {
                auto delay = std::chrono::seconds(1);
                try {
                    static_cast<void>(raft.refresh_workers( ));
                    discard_closed_subscriptions( );
                } catch (...) {
                    // retry a failed refresh without interrupting host work
                    delay = std::chrono::seconds(2);
                }
                timer.wait_for(lock, stop, delay, [] { return false; });
            }
        });
    }

    State(const State&)            = delete;
    State& operator=(const State&) = delete;
    State(State&&)                 = delete;
    State& operator=(State&&)      = delete;

    ~State( ) {
        // stop later relay reads and let in-flight checks leave before
        // teardown.
        const std::unique_lock LOCK(relay_lifetime->mutex);
        relay_lifetime->current = nullptr;
    }

    [[nodiscard]] std::optional<PeerWorker> worker(
        const NodeId& node, const NodeIncarnation& incarnation) {
        const auto MEMBER = raft.control( ).member(node);
        if (!MEMBER || !MEMBER->worker ||
            MEMBER->worker->state == PeerWorkerState::LEFT ||
            MEMBER->worker->incarnation != incarnation) {
            return std::nullopt;
        }
        return MEMBER->worker;
    }

    [[nodiscard]] CoreStatus change_membership(
        v1::WorkerCommand::ActionCase action) {
        v1::WorkerCommand command;
        command.mutable_process( )->set_node_id(local.node_id.value);
        command.mutable_process( )->set_incarnation(local.incarnation.value);
        switch (action) {
            case v1::WorkerCommand::kJoin:
                command.set_join(true);
                break;
            case v1::WorkerCommand::kDrain:
                command.set_drain(true);
                break;
            case v1::WorkerCommand::kLeave:
                command.set_leave(true);
                break;
            default:
                return CoreStatus::INVALID;
        }
        if (action == v1::WorkerCommand::kDrain) {
            raft.control( ).destination( ).set_draining(true);
        }
        const auto RESULT = raft.submit_worker(command);
        const auto STATUS =
            RESULT ? status(RESULT->status( )) : CoreStatus::UNAVAILABLE;
        if ((STATUS == CoreStatus::APPLIED ||
             STATUS == CoreStatus::UNCHANGED) &&
            !raft.refresh_workers( )) {
            return CoreStatus::UNAVAILABLE;
        }
        return STATUS;
    }

    [[nodiscard]] std::optional<SourceSnapshot> source(const SourceId& id) {
        auto command = source_command(id);
        command.set_read(true);
        const auto REPLY = raft.submit_source(command);
        if (!REPLY || !REPLY->has_source( )) {
            return std::nullopt;
        }
        auto entry = decode_source_record(REPLY->source( ));
        return entry && entry->id == id
                   ? std::optional{std::move(entry->source)}
                   : std::nullopt;
    }

    [[nodiscard]] std::optional<v1::SourceCommandResult> mutate(
        const v1::SourceCommand& command) {
        v1::SourceCommandResult result;
        constexpr std::size_t   MAX_COMMAND_BYTES = std::size_t{128} * 1024;
        if (command.source_id( ).empty( ) || command.request_id( ).empty( ) ||
            command.ByteSizeLong( ) > MAX_COMMAND_BYTES) {
            result.set_status(static_cast<std::uint32_t>(CoreStatus::INVALID));
            return result;
        }
        if (!worker(local.node_id, local.incarnation)) {
            return std::nullopt;
        }
        auto reply = raft.submit_source(command);
        if (reply) {
            return reply;
        }
        result.set_status(
            static_cast<std::uint32_t>(CoreStatus::OUTCOME_UNKNOWN));
        return result;
    }

    [[nodiscard]] SubscriptionRoute route(const SubscriptionTarget& target) {
        SubscriptionRoute result{.target = target};
        if (!worker(local.node_id, local.incarnation) ||
            target.representation.value.empty( )) {
            return result;
        }
        const auto SOURCE = source(target.source_id);
        if (!SOURCE || SOURCE->removed || SOURCE->retiring) {
            return result;
        }
        auto ready = resolve_source_route(local.node_id, local.incarnation,
                                          SOURCE->attempt, SOURCE->observation);
        if (ready && worker(ready->stream.assignment.owner_id,
                            ready->stream.assignment.owner_incarnation)) {
            result.kind   = ready->kind == SourceRouteKind::LOCAL
                                ? SubscriptionRouteKind::LOCAL
                                : SubscriptionRouteKind::REMOTE;
            result.stream = std::move(ready->stream);
        }
        return result;
    }

    [[nodiscard]] bool relay_allowed(const PeerFeedKey& key) {
        const auto ROUTE = route({.source_id = key.stream.assignment.source_id,
                                  .representation = key.representation_key});
        return ROUTE.kind == SubscriptionRouteKind::LOCAL &&
               ROUTE.stream == key.stream &&
               worker(key.serving_node_id, key.serving_incarnation) &&
               host.allowed && host.allowed(relay_request(key));
    }

    struct BoundSubscriptions {
        SessionReservationKey        key;
        std::uint64_t                revision = 0;
        std::set<SubscriptionTarget> targets;
    };

    [[nodiscard]] bool bound(const SessionReservationKey& key) {
        return raft.control( ).destination( ).is_active(key);
    }

    [[nodiscard]] bool bound(const SessionAdmissionTicket& ticket) {
        return ticket.cluster_id == local.cluster_id &&
               worker(local.node_id, local.incarnation) &&
               bound(reservation_key(ticket));
    }

    void discard_closed_subscriptions( ) {
        const std::scoped_lock LOCK(subscriptions_mutex);
        std::erase_if(subscriptions, [this](const auto& item) {
            return !bound(item.second.key);
        });
    }

    [[nodiscard]] bool subscribed(const SessionAdmissionTicket& ticket,
                                  const SubscriptionTarget&     target) {
        const std::scoped_lock LOCK(subscriptions_mutex);
        const auto             ITEM = subscriptions.find(ticket.reservation_id);
        return ITEM != subscriptions.end( ) &&
               ITEM->second.key == reservation_key(ticket) &&
               ITEM->second.targets.contains(target) && bound(ticket);
    }

    NodeRegistration                          local;
    std::size_t                               shard_count;
    ClusterRelayHost                          host;
    std::mutex                                subscriptions_mutex;
    std::map<std::string, BoundSubscriptions> subscriptions;
    std::mutex                                dispatch_mutex;
    std::set<SourceId>                        dispatching;
    PeerRaftNode                              raft;
    PeerRelayPool                             feeds;
    std::shared_ptr<RelayLifetime>            relay_lifetime;
    std::jthread                              membership_poll;
};

ClusterCore::ClusterCore(const ClusterOptions& options, const ClusterTls& tls,
                         ClusterRelayHost relays)
    : state(std::make_unique<State>(resolve_options(options, tls), tls,
                                    std::move(relays))) {}

ClusterCore::~ClusterCore( ) = default;

int ClusterCore::port( ) const { return state->raft.control( ).port( ); }

CoreStatus ClusterCore::join_node( ) {
    return state->change_membership(v1::WorkerCommand::kJoin);
}

CoreUpdate ClusterCore::enroll_worker(const ClusterEndpoint& endpoint,
                                      std::uint64_t expected_revision) {
    if (endpoint.voter_incarnation) {
        return {.status = CoreStatus::INVALID};
    }
    return state->raft.enroll_worker(peer_endpoint(endpoint),
                                     expected_revision);
}

std::optional<ClusterWorkerEnrollment> ClusterCore::read_worker_enrollment(
    const NodeId& node) const {
    if (!state->raft.refresh_workers( )) {
        return std::nullopt;
    }
    const auto MEMBER = state->raft.control( ).member(node);
    if (!MEMBER || MEMBER->endpoint_revision == 0) {
        return std::nullopt;
    }
    return ClusterWorkerEnrollment{
        .endpoint = {.node            = MEMBER->endpoint.node,
                     .address         = MEMBER->endpoint.address,
                     .certificate_dns = MEMBER->endpoint.certificate_dns},
        .revision = MEMBER->endpoint_revision};
}

CoreStatus ClusterCore::drain_node( ) {
    return state->change_membership(v1::WorkerCommand::kDrain);
}

CoreStatus ClusterCore::leave_node( ) {
    if (!state->raft.refresh_workers( )) {
        return CoreStatus::UNAVAILABLE;
    }
    const auto& local  = state->local;
    const auto  MEMBER = state->raft.control( ).member(local.node_id);
    if (MEMBER && MEMBER->worker &&
        MEMBER->worker->incarnation == local.incarnation &&
        MEMBER->worker->state == PeerWorkerState::LEFT) {
        return CoreStatus::UNCHANGED;
    }
    const auto NODE = read_local_node( );
    if (!NODE) {
        return CoreStatus::UNAVAILABLE;
    }
    if (!NODE->draining || NODE->assigned_sources != 0 ||
        NODE->active_sessions != 0 || NODE->pending_reservations != 0) {
        return CoreStatus::BUSY;
    }
    return state->change_membership(v1::WorkerCommand::kLeave);
}

std::optional<NodeSnapshot> ClusterCore::read_local_node( ) const {
    if (!state->raft.refresh_workers( )) {
        return std::nullopt;
    }
    const auto& local     = state->local;
    const auto  MEMBER    = state->worker(local.node_id, local.incarnation);
    const auto  DIRECTORY = read_source_directory( );
    if (!MEMBER || !DIRECTORY) {
        return std::nullopt;
    }
    const auto COUNT =
        std::ranges::count_if(DIRECTORY->entries, [&local](const auto& entry) {
            const auto& owner = entry.source.assignment;
            return owner && owner->owner_id == local.node_id &&
                   owner->owner_incarnation == local.incarnation;
        });
    const auto LOAD = state->raft.control( ).destination( ).load( );
    return NodeSnapshot{.draining = MEMBER->state == PeerWorkerState::DRAINING,
                        .assigned_sources     = static_cast<std::size_t>(COUNT),
                        .active_sessions      = LOAD.active_sessions,
                        .pending_reservations = LOAD.pending_reservations};
}

CoreStatus ClusterCore::retire_failed_worker(const NodeId&          node,
                                             const NodeIncarnation& failed,
                                             std::string_view       evidence) {
    return state->raft.retire_failed_worker(node, failed, evidence);
}

std::optional<ClusterAuthority> ClusterCore::read_local_authority(
    std::size_t shard) const {
    return state->raft.read_local_authority(shard);
}

CoreStatus ClusterCore::add_voter(std::size_t shard, const NodeId& standby) {
    return state->raft.add_voter(shard, standby);
}

CoreStatus ClusterCore::remove_voter(std::size_t shard, const NodeId& member) {
    return state->raft.remove_voter(shard, member);
}

CoreStatus ClusterCore::transfer_leadership(std::size_t   shard,
                                            const NodeId& successor) {
    return state->raft.transfer_leadership(shard, successor);
}

std::unique_ptr<ClientSessionAdmission> ClusterCore::client_admission( ) {
    return state->raft.client_admission( );
}

CoreUpdate ClusterCore::register_source(
    const SourceId& id, std::string_view request_id, std::string definition,
    std::optional<std::uint64_t> tombstone_revision) {
    auto command = source_command(id, request_id, tombstone_revision);
    command.set_register_definition(std::move(definition));
    return source_update(state->mutate(command));
}

std::optional<SourceSnapshot> ClusterCore::read_source(
    const SourceId& id) const {
    return state->source(id);
}

CoreUpdate ClusterCore::update_source(const SourceId&  id,
                                      std::string_view request_id,
                                      std::uint64_t    expected_revision,
                                      std::string      definition) {
    auto command = source_command(id, request_id, expected_revision);
    command.set_update_definition(std::move(definition));
    return source_update(state->mutate(command));
}

CoreUpdate ClusterCore::remove_source(const SourceId&  id,
                                      std::string_view request_id,
                                      std::uint64_t    expected_revision) {
    auto command = source_command(id, request_id, expected_revision);
    command.set_remove(true);
    return source_update(state->mutate(command));
}

std::optional<ClusterSourceDirectory> ClusterCore::read_source_directory(
    const std::optional<ClusterSourceCursor>& after) const {
    if (after && (after->cluster_id != state->local.cluster_id ||
                  after->shards.size( ) != state->shard_count)) {
        return std::nullopt;
    }
    ClusterSourceDirectory directory{
        .cursor  = {.cluster_id = state->local.cluster_id, .shards = {}},
        .entries = {}};
    std::map<SourceId, SourceSnapshot> records;
    for (std::size_t index = 0; index < state->shard_count; ++index) {
        auto cursor = after ? after->shards.at(index) : 0;
        bool more   = true;
        while (more) {
            const auto RESULT = state->raft.source_directory(index, cursor);
            if (!RESULT || status(RESULT->status( )) != CoreStatus::UNCHANGED ||
                !RESULT->has_cursor( ) || RESULT->cursor( ) < cursor ||
                (RESULT->more( ) && RESULT->cursor( ) == cursor)) {
                return std::nullopt;
            }
            more   = RESULT->more( );
            cursor = RESULT->cursor( );
            for (const auto& wire : RESULT->entries( )) {
                auto entry = decode_source_record(wire);
                if (!entry) {
                    return std::nullopt;
                }
                records.insert_or_assign(std::move(entry->id),
                                         std::move(entry->source));
            }
        }
        directory.cursor.shards.push_back(cursor);
    }
    for (auto& [id, source] : records) {
        directory.entries.push_back({.id = id, .source = std::move(source)});
    }
    return directory;
}

std::optional<ClusterSourceOwner> ClusterCore::choose_source_owner(
    const SourceId& id, std::span<const NodeId> eligible) const {
    if (!state->raft.refresh_workers( )) {
        return std::nullopt;
    }
    const auto DIRECTORY = read_source_directory( );
    if (!DIRECTORY) {
        return std::nullopt;
    }
    const auto SUBJECT =
        std::ranges::find(DIRECTORY->entries, id, &SourceDirectoryEntry::id);
    if (SUBJECT == DIRECTORY->entries.end( ) || SUBJECT->source.removed ||
        SUBJECT->source.removal_pending) {
        return std::nullopt;
    }
    std::vector<CountPlacementCandidate> candidates;
    std::map<NodeId, NodeIncarnation>    incarnations;
    for (const auto& node : eligible) {
        const auto MEMBER = state->raft.control( ).member(node);
        if (!MEMBER || !MEMBER->worker ||
            MEMBER->worker->state != PeerWorkerState::ACTIVE) {
            continue;
        }
        const auto& incarnation = MEMBER->worker->incarnation;
        incarnations.try_emplace(node, incarnation);
        const auto OWNS = [&node, &incarnation](const auto& item) {
            const auto& owner = item.source.assignment;
            return owner && owner->owner_id == node &&
                   owner->owner_incarnation == incarnation;
        };
        const bool OWNS_SUBJECT = OWNS(*SUBJECT);
        const auto COUNT = std::ranges::count_if(DIRECTORY->entries, OWNS) -
                           static_cast<std::ptrdiff_t>(OWNS_SUBJECT);
        candidates.push_back({.node_id        = node,
                              .count          = static_cast<std::size_t>(COUNT),
                              .has_local_feed = OWNS_SUBJECT});
    }
    const auto SELECTED = choose_least_loaded_node(candidates);
    return SELECTED ? std::optional{ClusterSourceOwner{
                          .node        = *SELECTED,
                          .incarnation = incarnations.at(*SELECTED)}}
                    : std::nullopt;
}

std::optional<std::vector<ClusterSourcePlacement>>
ClusterCore::plan_source_placements(const ClusterSourceEligibility& eligible,
                                    std::size_t limit) const {
    if (!eligible || !state->raft.refresh_workers( )) {
        return std::nullopt;
    }
    const auto DIRECTORY = read_source_directory( );
    if (!DIRECTORY) {
        return std::nullopt;
    }
    ClusterSourceLoads workers;
    for (const auto& id : state->raft.control( ).active_workers( )) {
        const auto MEMBER = state->raft.control( ).member(id);
        if (MEMBER && MEMBER->worker &&
            MEMBER->worker->state == PeerWorkerState::ACTIVE) {
            workers.try_emplace(
                id,
                ClusterSourceLoad{.incarnation = MEMBER->worker->incarnation});
        }
    }
    return propose_source_placements(DIRECTORY->entries, std::move(workers),
                                     eligible, limit);
}

CoreUpdate ClusterCore::assign_source(const SourceId&  id,
                                      std::string_view request_id,
                                      std::uint64_t    expected_revision,
                                      const ClusterSourceOwner& owner) {
    if (!state->raft.refresh_workers( )) {
        return { };
    }
    const auto WORKER = state->worker(owner.node, owner.incarnation);
    if (!WORKER || WORKER->state != PeerWorkerState::ACTIVE) {
        return { };
    }
    auto command = source_command(id, request_id, expected_revision);
    command.mutable_assign( )->set_node_id(owner.node.value);
    command.mutable_assign( )->set_incarnation(owner.incarnation.value);
    return source_update(state->mutate(command));
}

AttemptAuthorization ClusterCore::authorize_attempt(
    const SourceId& id, std::string_view request_id,
    std::uint64_t expected_revision, const UpstreamAttemptId& attempt_id) {
    auto command = source_command(id, request_id, expected_revision);
    command.set_authorize_attempt(attempt_id.value);
    const auto RESULT = state->mutate(command);
    const auto UPDATE = source_update(RESULT);
    return {.update  = UPDATE,
            .attempt = RESULT && RESULT->has_source( ) &&
                               (UPDATE.status == CoreStatus::APPLIED ||
                                UPDATE.status == CoreStatus::UNCHANGED)
                           ? decode_attempt(RESULT->source( ).attempt( ))
                           : std::nullopt};
}

CoreUpdate ClusterCore::begin_retirement(const UpstreamAttempt& attempt,
                                         std::string_view       request_id,
                                         std::uint64_t expected_revision) {
    auto command = source_command(attempt.assignment.source_id, request_id,
                                  expected_revision);
    *command.mutable_retire( ) = encode_attempt(attempt);
    return source_update(state->mutate(command));
}

std::optional<UpstreamObservation> ClusterCore::dispatch_source(
    SourceAcquisitionAdapter& adapter, ClusterSourceOperation operation,
    const UpstreamAttempt& attempt, std::string_view request_id,
    std::uint64_t expected_revision) {
    const auto& assignment = attempt.assignment;
    const auto& local      = state->local;
    if (assignment.owner_id != local.node_id ||
        assignment.owner_incarnation != local.incarnation ||
        !state->raft.refresh_workers( ) ||
        !state->worker(local.node_id, local.incarnation)) {
        return std::nullopt;
    }
    {
        const std::scoped_lock LOCK(state->dispatch_mutex);
        if (!state->dispatching.insert(assignment.source_id).second) {
            return std::nullopt;
        }
    }
    const auto RELEASE = [this, &assignment](const SourceId*) {
        const std::scoped_lock LOCK(state->dispatch_mutex);
        state->dispatching.erase(assignment.source_id);
    };
    const std::unique_ptr<const SourceId, decltype(RELEASE)> GUARD(
        &assignment.source_id, RELEASE);
    auto command =
        source_command(assignment.source_id, request_id, expected_revision);
    auto& begin                     = *command.mutable_begin_dispatch( );
    *begin.mutable_attempt( )       = encode_attempt(attempt);
    SourceAdapterOperation callback = nullptr;
    switch (operation) {
        case ClusterSourceOperation::ACQUIRE:
            begin.set_operation(v1::SourceCommand::DISPATCH_ACQUIRE);
            callback = &SourceAcquisitionAdapter::acquire;
            break;
        case ClusterSourceOperation::RETIRE:
            begin.set_operation(v1::SourceCommand::DISPATCH_RETIRE);
            callback = &SourceAcquisitionAdapter::retire;
            break;
        case ClusterSourceOperation::INSPECT:
            begin.set_operation(v1::SourceCommand::DISPATCH_INSPECT);
            callback = &SourceAcquisitionAdapter::inspect_attempt;
            break;
    }
    if (callback == nullptr) {
        return std::nullopt;
    }
    const auto UPDATE = source_update(state->mutate(command));
    if (UPDATE.status != CoreStatus::APPLIED) {
        return std::nullopt;
    }
    const auto CURRENT = state->source(assignment.source_id);
    if (!CURRENT || CURRENT->revision != UPDATE.revision ||
        CURRENT->attempt != attempt) {
        return std::nullopt;
    }
    auto observation            = observe_upstream(adapter, callback, attempt);
    observation.source_revision = UPDATE.revision;
    return observation;
}

CoreUpdate ClusterCore::record_observation(
    const UpstreamObservation& observation, std::string_view request_id,
    std::uint64_t expected_revision) {
    auto command = source_command(observation.attempt.assignment.source_id,
                                  request_id, expected_revision);
    *command.mutable_observe( ) = encode_observation(observation);
    return source_update(state->mutate(command));
}

CoreUpdate ClusterCore::set_subscriptions(
    const SessionAdmissionTicket& ticket, std::uint64_t expected_revision,
    std::span<const SubscriptionTarget> desired) {
    if (!state->bound(ticket)) {
        return { };
    }
    std::set<SubscriptionTarget> next;
    for (const auto& target : desired) {
        if (target.source_id.value.empty( ) ||
            target.representation.value.empty( )) {
            return {.status = CoreStatus::INVALID};
        }
        next.insert(target);
    }
    const std::scoped_lock LOCK(state->subscriptions_mutex);
    if (!state->bound(ticket)) {
        return { };
    }
    const auto KEY = reservation_key(ticket);
    auto&      entry =
        state->subscriptions
            .try_emplace(ticket.reservation_id,
                         State::BoundSubscriptions{.key = KEY, .targets = {}})
            .first->second;
    if (entry.key != KEY) {
        return {.status = CoreStatus::CONFLICT};
    }
    if (entry.revision != expected_revision) {
        return {.status   = CoreStatus::STALE_REVISION,
                .revision = entry.revision};
    }
    if (next == entry.targets) {
        return {.status = CoreStatus::UNCHANGED, .revision = entry.revision};
    }
    if (entry.revision == (std::numeric_limits<std::uint64_t>::max)( )) {
        return {.status   = CoreStatus::REVISION_EXHAUSTED,
                .revision = entry.revision};
    }
    entry.targets = std::move(next);
    return {.status = CoreStatus::APPLIED, .revision = ++entry.revision};
}

std::optional<SubscriptionSnapshot> ClusterCore::read_subscriptions(
    const SessionAdmissionTicket& ticket) const {
    std::vector<SubscriptionTarget> targets;
    SubscriptionSnapshot            snapshot;
    {
        const std::scoped_lock LOCK(state->subscriptions_mutex);
        if (!state->bound(ticket)) {
            return std::nullopt;
        }
        const auto ITEM = state->subscriptions.find(ticket.reservation_id);
        if (ITEM != state->subscriptions.end( )) {
            if (ITEM->second.key != reservation_key(ticket)) {
                return std::nullopt;
            }
            snapshot.revision = ITEM->second.revision;
            targets.assign(ITEM->second.targets.begin( ),
                           ITEM->second.targets.end( ));
        }
    }
    for (const auto& target : targets) {
        snapshot.routes.push_back(state->route(target));
    }
    return snapshot;
}

SubscriptionRoute ClusterCore::resolve_route(
    const SubscriptionTarget& target) const {
    return state->route(target);
}

std::vector<PeerRelayDemand> ClusterCore::read_peer_demand( ) const {
    std::map<SubscriptionTarget, std::size_t> counts;
    {
        const std::scoped_lock LOCK(state->subscriptions_mutex);
        for (const auto& item : state->subscriptions) {
            const auto& subscriber = item.second;
            if (state->bound(subscriber.key)) {
                for (const auto& target : subscriber.targets) {
                    ++counts[target];
                }
            }
        }
    }
    std::vector<PeerRelayDemand> demand;
    for (const auto& [target, count] : counts) {
        auto route = state->route(target);
        if (route.kind == SubscriptionRouteKind::REMOTE && route.stream) {
            demand.push_back({.stream         = std::move(*route.stream),
                              .representation = target.representation,
                              .subscribers    = count});
        }
    }
    return demand;
}

std::unique_ptr<ClusterRelaySubscription> ClusterCore::subscribe_relay(
    const SessionAdmissionTicket& ticket, const SubscriptionTarget& target) {
    if (!state->subscribed(ticket, target)) {
        return nullptr;
    }
    const auto ROUTE = state->route(target);
    if (ROUTE.kind != SubscriptionRouteKind::REMOTE || !ROUTE.stream) {
        return nullptr;
    }
    const PeerFeedKey KEY{.stream              = *ROUTE.stream,
                          .representation_key  = target.representation,
                          .serving_node_id     = state->local.node_id,
                          .serving_incarnation = state->local.incarnation};
    auto              subscription = state->feeds.subscribe(KEY);
    if (!subscription) {
        return nullptr;
    }
    return std::make_unique<ReceivingRelay>(
        std::move(subscription), [lifetime = state->relay_lifetime, ticket,
                                  target, stream = KEY.stream] {
            const std::shared_lock LOCK(lifetime->mutex);
            auto* const            CURRENT = lifetime->current;
            return CURRENT != nullptr && CURRENT->subscribed(ticket, target) &&
                   CURRENT->route(target).stream == stream;
        });
}

}  // namespace patchbay
