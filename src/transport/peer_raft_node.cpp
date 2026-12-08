/*
 * start nuraft replicas for the configured shard voters. deliver raft
 * requests on the existing peer connection without blocking the sender's
 * raft lock. apply authority commands on the shard leader and catch up
 * prepared standby replicas before they take part in voting.
 * apply committed worker endpoints before their lifecycle records and use
 * shard zero to confirm membership before sharing startup configuration.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include "peer_raft_node.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <libnuraft/asio_service.hxx>
#include <libnuraft/context.hxx>
#include <libnuraft/logger.hxx>
#include <libnuraft/raft_server_handler.hxx>
#include <libnuraft/rpc_cli_factory.hxx>
#include <libnuraft/rpc_listener.hxx>
#include <map>
#include <mutex>
#include <ranges>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "nuraft_booking_machine.hpp"
#include "peer_session_admission.hpp"
#include "raft_entry_wire.hpp"
#include "worker_endpoint_wire.hpp"

namespace patchbay::transport {
namespace {

using nuraft::cs_new;
using nuraft::ptr;

constexpr auto         VOTE_RPC_TIMEOUT  = std::chrono::milliseconds(400);
constexpr std::int32_t CLIENT_TIMEOUT_MS = 700;
constexpr std::int32_t HEARTBEAT_MS      = 100;
constexpr std::int32_t ELECTION_MIN_MS   = 500;
constexpr std::int32_t ELECTION_MAX_MS   = 900;

/* complete outbound rpc callbacks away from the originating raft lock. */
class RaftSendQueue {
public:
    explicit RaftSendQueue(std::size_t threads) {
        for (std::size_t index = 0; index < threads; ++index) {
            workers.emplace_back(
                [this](const std::stop_token& stop) { run(stop); });
        }
    }

    void put(std::function<void( )> task) {
        const std::scoped_lock LOCK(mutex);
        tasks.push_back(std::move(task));
        ready.notify_one( );
    }

    void close( ) {
        for (auto& worker : workers) {
            worker.request_stop( );
        }
        workers.clear( );
    }

private:
    void run(const std::stop_token& stop) {
        std::unique_lock lock(mutex);
        while (ready.wait(lock, stop, [this] { return !tasks.empty( ); }) &&
               !stop.stop_requested( )) {
            auto task = std::move(tasks.front( ));
            tasks.pop_front( );
            lock.unlock( );
            task( );
            lock.lock( );
        }
    }

    std::mutex                         mutex;
    std::condition_variable_any        ready;
    std::deque<std::function<void( )>> tasks;
    std::vector<std::jthread>          workers;
};

[[nodiscard]] bool shard_request(std::uint32_t kind) {
    switch (kind) {
        case nuraft::append_entries_request:
        case nuraft::request_vote_request:
        case nuraft::pre_vote_request:
        case nuraft::ping_request:
        case nuraft::reconnect_request:
        case nuraft::custom_notification_request:
        case nuraft::install_snapshot_request:
        case nuraft::join_cluster_request:
        case nuraft::leave_cluster_request:
            return true;
        default:
            return false;
    }
}

[[nodiscard]] v1::RaftExchange encode_request(std::uint64_t    shard,
                                              nuraft::req_msg& request) {
    v1::RaftExchange wire;
    wire.set_shard(shard);
    wire.set_source(request.get_src( ));
    wire.set_target(request.get_dst( ));
    wire.set_kind(static_cast<std::uint32_t>(request.get_type( )));
    wire.set_term(request.get_term( ));
    wire.set_last_term(request.get_last_log_term( ));
    wire.set_last_index(request.get_last_log_idx( ));
    wire.set_commit_index(request.get_commit_idx( ));
    for (const auto& entry : request.log_entries( )) {
        *wire.add_entries( ) = detail::encode_entry(*entry);
    }
    return wire;
}

[[nodiscard]] ptr<nuraft::resp_msg> decode_response(
    const v1::RaftExchangeReply& wire, const nuraft::req_msg& request) {
    if (wire.source( ) != request.get_dst( ) ||
        wire.target( ) != request.get_src( ) ||
        wire.kind( ) != static_cast<std::uint32_t>(request.get_type( )) + 1) {
        return nullptr;
    }
    auto response = cs_new<nuraft::resp_msg>(
        wire.term( ), static_cast<nuraft::msg_type>(wire.kind( )),
        wire.source( ), wire.target( ), wire.next_index( ), wire.accepted( ));
    response->set_next_batch_size_hint_in_bytes(wire.batch_hint( ));
    if (wire.has_context( )) {
        response->set_ctx(detail::to_buffer(wire.context( )));
    }
    return response;
}

/* perform request delivery outside raft's lock. */
ptr<nuraft::resp_msg> send_request(PeerControlNode& node, const NodeId& peer,
                                   std::uint64_t             shard,
                                   nuraft::req_msg&          request,
                                   std::chrono::milliseconds budget) {
    if (!shard_request(request.get_type( ))) {
        return nullptr;
    }
    try {
        const auto WIRE =
            node.exchange(peer, encode_request(shard, request), budget);
        return WIRE ? decode_response(*WIRE, request) : nullptr;
    } catch (...) {
        return nullptr;
    }
}

class ShardRpcClient final : public nuraft::rpc_client {
public:
    ShardRpcClient(PeerControlNode& node, RaftSendQueue& sends, NodeId peer,
                   std::uint64_t shard, std::uint64_t id)
        : control(node),
          queue(sends),
          destination(std::move(peer)),
          shard_index(shard),
          connection_id(id) {}

    void send(ptr<nuraft::req_msg>& request, nuraft::rpc_handler& done,
              std::uint64_t timeout) override {
        const auto BUDGET =
            std::in_range<std::chrono::milliseconds::rep>(timeout) &&
                    timeout > 0
                ? std::min(VOTE_RPC_TIMEOUT, std::chrono::milliseconds(timeout))
                : VOTE_RPC_TIMEOUT;
        queue.get( ).put([node = control, peer = destination,
                          shard = shard_index, request, done,
                          BUDGET]( ) mutable {
            auto response =
                send_request(node.get( ), peer, shard, *request, BUDGET);
            ptr<nuraft::rpc_exception> error;
            if (!response) {
                error = cs_new<nuraft::rpc_exception>(
                    "shard replica unavailable", request);
            }
            done(response, error);
        });
    }

    [[nodiscard]] std::uint64_t get_id( ) const override {
        return connection_id;
    }
    [[nodiscard]] bool is_abandoned( ) const override { return false; }

private:
    std::reference_wrapper<PeerControlNode> control;
    std::reference_wrapper<RaftSendQueue>   queue;
    NodeId                                  destination;
    std::uint64_t                           shard_index;
    std::uint64_t                           connection_id;
};

class ShardRpcFactory final : public nuraft::rpc_client_factory {
public:
    ShardRpcFactory(PeerControlNode& node, RaftSendQueue& queue,
                    std::uint64_t shard)
        : control(node), sends(queue), shard_index(shard) {}

    ptr<nuraft::rpc_client> create_client(
        const std::string& endpoint) override {
        // raft's endpoint holds a stable node id. the dialer resolves its
        // address.
        return cs_new<ShardRpcClient>(control.get( ), sends.get( ),
                                      NodeId{.value = endpoint}, shard_index,
                                      ++id);
    }

private:
    std::reference_wrapper<PeerControlNode> control;
    std::reference_wrapper<RaftSendQueue>   sends;
    std::uint64_t                           shard_index;
    std::atomic<std::uint64_t>              id{0};
};

/* the existing peer control service accepts voter exchanges. */
class ShardListener final : public nuraft::rpc_listener {
public:
    void listen(ptr<nuraft::msg_handler>&) override {}
    void stop( ) override {}
};

[[nodiscard]] bool voting(const nuraft::srv_config& member) {
    return !member.is_learner( ) && !member.is_new_joiner( );
}

[[nodiscard]] bool local_voting(const nuraft::raft_server& replica) {
    const auto MEMBER = replica.get_srv_config(replica.get_id( ));
    return MEMBER && voting(*MEMBER);
}

[[nodiscard]] CoreStatus configuration_result(nuraft::cmd_result_code result) {
    using enum nuraft::cmd_result_code;
    switch (result) {
        case OK:
        case CONFIG_CHANGING:
        case SERVER_IS_JOINING:
        case SERVER_IS_LEAVING:
        case SERVER_ALREADY_EXISTS:
            return CoreStatus::BUSY;
        case NOT_LEADER:
            return CoreStatus::UNAVAILABLE;
        case BAD_REQUEST:
            return CoreStatus::INVALID;
        case CANNOT_REMOVE_LEADER:
            return CoreStatus::CONFLICT;
        default:
            return CoreStatus::OUTCOME_UNKNOWN;
    }
}

}  // namespace

struct PeerRaftNode::State : nuraft::raft_server_handler {
    State(PeerRaftOptions configuration, const PeerTlsMaterial& tls,
          PeerRelayOperations relays)
        : options(std::move(configuration)), sends(4) {
        if (!options.shards ||
            options.shards->cluster_id( ) != options.node.cluster_id ||
            (options.node.mode == CoordinationMode::COORDINATOR &&
             options.shards->size( ) != 1)) {
            throw std::invalid_argument(
                "peer raft requires a matching shard map");
        }
        for (std::size_t index = 0; index < options.shards->size( ); ++index) {
            for (const auto& voter : options.shards->voters(index)) {
                if (std::ranges::find(options.peers, voter.node,
                                      &PeerEndpoint::node) ==
                    options.peers.end( )) {
                    throw std::invalid_argument(
                        "voter has no configured peer endpoint");
                }
            }
        }
        control = std::make_unique<PeerControlNode>(
            PeerControlOptions{
                .node                 = options.node,
                .listener             = options.listener,
                .endpoints            = options.peers,
                .reservation_lifetime = options.reservation_lifetime,
                .rpc_timeout          = options.rpc_timeout,
                .replica              = options.replica},
            tls,
            [this](PeerBookingOperation, const NodeId&, const NodeIncarnation&,
                   const SessionReservationKey& key) {
                v1::BookingCommand command;
                command.mutable_read( )->set_session_id(key.session_id.value);
                command.mutable_read( )->set_generation(
                    key.session_generation.value);
                const auto RECORD = route(key.session_id, command);
                if (!RECORD) {
                    return PeerBookingAccess::UNAVAILABLE;
                }
                return RECORD->has_record( ) &&
                               decode_reservation_key(
                                   RECORD->record( ).key( )) == key
                           ? PeerBookingAccess::ALLOWED
                           : PeerBookingAccess::DENIED;
            },
            std::move(relays),
            PeerAuthorityOperations{
                .exchange =
                    [this](const v1::RaftExchange& request) {
                        return exchange(request);
                    },
                .submit =
                    [this](std::uint64_t             shard,
                           const v1::BookingCommand& command) {
                        return local_submit(shard, command);
                    },
                .bootstrap =
                    [this](const NodeId& node) {
                        return bootstrap_worker(node);
                    },
            });
        nuraft::asio_service::options timer_options;
        timer_options.thread_pool_size_ = 2;
        scheduler = cs_new<nuraft::asio_service>(timer_options);
        try {
            for (std::size_t index = 0; index < options.shards->size( );
                 ++index) {
                start_replica(index);
            }
            ready = true;
        } catch (...) {
            stop( );
            throw;
        }
    }

    State(const State&)            = delete;
    State& operator=(const State&) = delete;
    State(State&&)                 = delete;
    State& operator=(State&&)      = delete;
    ~State( ) { stop( ); }

    [[nodiscard]] std::optional<v1::BookingCommandResult> route(
        const SessionId& session, const v1::BookingCommand& command) {
        if (stopping || session.value.empty( )) {
            return std::nullopt;
        }
        const auto SHARD = command.has_request( )
                               ? options.shards->request_shard(
                                     command.request( ).request_id( ))
                               : options.shards->shard(session);
        return route_shard(SHARD, command);
    }

    [[nodiscard]] std::optional<v1::BookingCommandResult> route_shard(
        std::size_t shard, const v1::BookingCommand& command) {
        if (!ready || stopping || shard >= options.shards->size( )) {
            return std::nullopt;
        }
        if (auto result = local_submit(shard, command)) {
            return result;
        }
        for (const auto& voter : options.shards->voters(shard)) {
            if (voter.node != options.node.node_id) {
                auto result = control->submit(voter.node, shard, command);
                if (result) {
                    return result;
                }
            }
        }
        return std::nullopt;
    }

    [[nodiscard]] std::optional<v1::WorkerCommandResult> submit_worker(
        const v1::WorkerCommand& command) {
        v1::BookingCommand envelope;
        *envelope.mutable_worker( ) = command;
        auto result                 = route_shard(0, envelope);
        return result && result->has_worker( )
                   ? std::optional{std::move(*result->mutable_worker( ))}
                   : std::nullopt;
    }

    [[nodiscard]] bool refresh_workers( ) {
        const std::scoped_lock LOCK(worker_updates);
        v1::WorkerCommand      command;
        while (ready && !stopping) {
            command.set_read_after(worker_cursor);
            const auto RESULT = submit_worker(command);
            if (!RESULT || RESULT->status( ) != static_cast<std::uint32_t>(
                                                    CoreStatus::UNCHANGED)) {
                return false;
            }
            for (const auto& entry : RESULT->changes( )) {
                if (entry.revision( ) != worker_cursor + 1) {
                    return false;
                }
                const auto STATUS = apply_worker_record(entry);
                if (STATUS != CoreStatus::APPLIED &&
                    STATUS != CoreStatus::UNCHANGED) {
                    return false;
                }
                worker_cursor = entry.revision( );
            }
            if (RESULT->cursor( ) != worker_cursor) {
                return false;
            }
            if (RESULT->changes( ).empty( )) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] CoreUpdate enroll_worker(
        const PeerEndpoint& endpoint, std::uint64_t expected_revision) const {
        const auto PIN = control->check_worker_endpoint(endpoint);
        if (PIN != CoreStatus::UNCHANGED) {
            return {.status = PIN};
        }
        auto                  wire = encode_worker_endpoint(endpoint);
        constexpr std::size_t MAX_ENDPOINT_BYTES = 1024;
        if (wire.ByteSizeLong( ) > MAX_ENDPOINT_BYTES) {
            return {.status = CoreStatus::INVALID};
        }
        const auto LEADER = confirmed_leader(0);
        if (!LEADER) {
            return {.status = CoreStatus::UNAVAILABLE};
        }
        v1::BookingCommand envelope;
        auto& enrollment = *envelope.mutable_worker( )->mutable_enroll( );
        *enrollment.mutable_endpoint( ) = std::move(wire);
        enrollment.set_expected_revision(expected_revision);
        const auto RESULT = submit_booking_command(*LEADER, envelope);
        if (!RESULT || !RESULT->has_worker( )) {
            return {.status = CoreStatus::OUTCOME_UNKNOWN};
        }
        const auto& worker = RESULT->worker( );
        return {.status   = static_cast<CoreStatus>(worker.status( )),
                .revision = worker.endpoint_revision( )};
    }

    [[nodiscard]] CoreStatus retire_failed_worker(const NodeId&          node,
                                                  const NodeIncarnation& failed,
                                                  std::string_view evidence) {
        constexpr std::size_t MAX_EVIDENCE_BYTES = 1024;
        if (node.value.empty( ) || failed.value.empty( ) || evidence.empty( ) ||
            evidence.size( ) > MAX_EVIDENCE_BYTES ||
            (node == options.node.node_id &&
             failed == options.node.incarnation) ||
            !control->member(node)) {
            return CoreStatus::INVALID;
        }
        const auto LOCAL = replicas.find(0);
        if (!ready || stopping || LOCAL == replicas.end( ) ||
            !LOCAL->second->is_leader( ) || !control->local_is_voter( )) {
            return CoreStatus::UNAVAILABLE;
        }
        v1::BookingCommand envelope;
        auto&              command = *envelope.mutable_worker( );
        command.mutable_process( )->set_node_id(node.value);
        command.mutable_process( )->set_incarnation(failed.value);
        command.set_retire_failed_evidence(evidence);
        const auto RESULT = local_submit(0, envelope);
        return RESULT && RESULT->has_worker( )
                   ? static_cast<CoreStatus>(RESULT->worker( ).status( ))
                   : CoreStatus::OUTCOME_UNKNOWN;
    }

    [[nodiscard]] ptr<nuraft::raft_server> confirmed_leader(
        std::size_t shard) const {
        const auto LOCAL = replicas.find(shard);
        if (stopping || LOCAL == replicas.end( ) ||
            !control->local_is_voter( ) || !LOCAL->second->is_leader( ) ||
            !local_voting(*LOCAL->second)) {
            return nullptr;
        }
        auto&              replica = *LOCAL->second;
        const auto         TERM    = replica.get_term( );
        v1::BookingCommand barrier;
        barrier.set_authority_barrier(true);
        if (!submit_booking_command(replica, barrier) ||
            !replica.is_leader( ) || replica.get_term( ) != TERM) {
            return nullptr;
        }
        return LOCAL->second;
    }

    [[nodiscard]] const PeerShardVoter* configured_replica(
        std::size_t shard, const NodeId& node) const {
        if (shard >= options.shards->size( )) {
            return nullptr;
        }
        const auto MEMBERS = options.shards->voters(shard);
        const auto FOUND =
            std::ranges::find(MEMBERS, node, &PeerShardVoter::node);
        return FOUND != MEMBERS.end( ) ? &*FOUND : nullptr;
    }

    PeerRaftOptions                                 options;
    RaftSendQueue                                   sends;
    ptr<nuraft::asio_service>                       scheduler;
    std::map<std::size_t, ptr<nuraft::raft_server>> replicas;
    std::atomic<bool>                               ready{false};
    std::atomic<bool>                               stopping{false};
    std::unique_ptr<PeerControlNode>                control;
    std::mutex                                      worker_updates;
    std::uint64_t                                   worker_cursor = 0;
    std::mutex                                      configuration_changes;

private:
    [[nodiscard]] CoreStatus apply_worker_record(
        const v1::WorkerRecord& entry) const {
        if (entry.has_endpoint( )) {
            if (entry.has_process( ) || entry.has_failure_evidence( ) ||
                entry.status( ) != v1::WORKER_STATUS_UNSPECIFIED) {
                return CoreStatus::INVALID;
            }
            return control->apply_worker_endpoint(
                decode_worker_endpoint(entry.endpoint( )), entry.revision( ));
        }
        auto worker = PeerWorkerState::LEFT;
        switch (entry.status( )) {
            case v1::WORKER_STATUS_ACTIVE:
                worker = PeerWorkerState::ACTIVE;
                break;
            case v1::WORKER_STATUS_DRAINING:
                worker = PeerWorkerState::DRAINING;
                break;
            case v1::WORKER_STATUS_LEFT:
                break;
            default:
                return CoreStatus::INVALID;
        }
        return control->apply_worker(
            NodeId{.value = entry.process( ).node_id( )},
            PeerWorker{
                .incarnation = {.value = entry.process( ).incarnation( )},
                .revision    = entry.revision( ),
                .state       = worker});
    }

    [[nodiscard]] std::optional<v1::ClusterBootstrapReply> bootstrap_worker(
        const NodeId& node) {
        if (!options.bootstrap || !refresh_workers( )) {
            return std::nullopt;
        }
        const auto MEMBER = control->member(node);
        if (!MEMBER || MEMBER->endpoint_revision == 0) {
            return std::nullopt;
        }
        auto response = *options.bootstrap;
        *response.mutable_caller_endpoint( ) =
            encode_worker_endpoint(MEMBER->endpoint);
        return response;
    }

    void start_replica(std::size_t shard) {
        const auto VOTERS = options.shards->voters(shard);
        const auto LOCAL  = std::ranges::find(VOTERS, options.node.node_id,
                                              &PeerShardVoter::node);
        if (LOCAL == VOTERS.end( )) {
            return;
        }
        auto config = cs_new<nuraft::cluster_config>( );
        for (const auto& voter : VOTERS) {
            if ((!LOCAL->standby && !voter.standby) ||
                voter.node == LOCAL->node) {
                auto member = cs_new<nuraft::srv_config>(voter.voter_id,
                                                         voter.node.value);
                member->set_learner(voter.standby);
                config->get_servers( ).push_back(std::move(member));
            }
        }
        std::string standby_lineage;
        if (std::ranges::any_of(VOTERS, &PeerShardVoter::standby)) {
            for (const auto& voter : VOTERS) {
                standby_lineage += std::to_string(voter.voter_id) + ":" +
                                   (voter.standby ? "1:" : "0:") +
                                   std::to_string(voter.node.value.size( )) +
                                   ":" + voter.node.value;
            }
        }
        const auto DATABASE =
            options.storage_directory /
            ("session-shard-" + std::to_string(shard) + ".db");
        auto storage = cs_new<RaftSqliteStorage>(
            DATABASE, options.storage_mode, options.node.cluster_id, shard,
            LOCAL->voter_id, *config, standby_lineage);
        ptr<nuraft::state_machine> machine = cs_new<NuRaftBookingMachine>(
            options.shards, shard, storage, options.node.mode);
        ptr<nuraft::state_mgr>          manager  = storage;
        ptr<nuraft::rpc_listener>       listener = cs_new<ShardListener>( );
        ptr<nuraft::rpc_client_factory> factory =
            cs_new<ShardRpcFactory>(*control, sends, shard);
        ptr<nuraft::logger>                 logger;
        ptr<nuraft::delayed_task_scheduler> timer = scheduler;
        nuraft::raft_params                 params;
        params.client_req_timeout_           = CLIENT_TIMEOUT_MS;
        params.heart_beat_interval_          = HEARTBEAT_MS;
        params.election_timeout_lower_bound_ = ELECTION_MIN_MS;
        params.election_timeout_upper_bound_ = ELECTION_MAX_MS;
        params.max_append_size_              = 16;
        params.snapshot_distance_            = 256;
        params.reserved_log_items_           = 64;
        params.use_new_joiner_type_          = true;
        params.log_sync_stop_gap_            = 1;
        nuraft::raft_server::init_options startup;
        const auto                        DURABLE_MEMBER =
            storage->load_config( )->get_server(LOCAL->voter_id);
        startup.skip_initial_election_timeout_ =
            !DURABLE_MEMBER || !voting(*DURABLE_MEMBER);
        // nuraft takes ownership of its context.
        // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
        auto* context = new nuraft::context(manager, machine, listener, logger,
                                            factory, timer, params);
        replicas.emplace(shard, cs_new<nuraft::raft_server>(context, startup));
    }

    void stop( ) {
        stopping = true;
        for (const auto& [shard, replica] : replicas) {
            replica->shutdown( );
        }
        sends.close( );
        scheduler->stop( );
        control->shutdown( );
    }

    [[nodiscard]] std::optional<v1::BookingCommandResult> local_submit(
        std::uint64_t shard, const v1::BookingCommand& command) const {
        if (!ready || stopping || !control->local_is_voter( ) ||
            !std::in_range<std::size_t>(shard)) {
            return std::nullopt;
        }
        const auto FOUND = replicas.find(static_cast<std::size_t>(shard));
        if (FOUND == replicas.end( ) || !FOUND->second->is_leader( ) ||
            !local_voting(*FOUND->second)) {
            return std::nullopt;
        }
        return submit_booking_command(*FOUND->second, command);
    }

    [[nodiscard]] std::optional<v1::RaftExchangeReply> exchange(
        const v1::RaftExchange& request) const {
        if (!ready || stopping ||
            !std::in_range<std::size_t>(request.shard( )) ||
            !shard_request(request.kind( ))) {
            return std::nullopt;
        }
        const auto INDEX   = static_cast<std::size_t>(request.shard( ));
        const auto REPLICA = replicas.find(INDEX);
        if (REPLICA == replicas.end( ) ||
            request.target( ) != REPLICA->second->get_id( )) {
            return std::nullopt;
        }
        const auto VOTERS = options.shards->voters(INDEX);
        const auto SENDER = std::ranges::find(VOTERS, request.source( ),
                                              &PeerShardVoter::voter_id);
        if (SENDER == VOTERS.end( ) ||
            SENDER->node.value != request.caller( ).process( ).node_id( )) {
            return std::nullopt;
        }
        auto& replica = *REPLICA->second;
        if (request.kind( ) == nuraft::join_cluster_request) {
            return invite_standby(replica, VOTERS, request);
        }
        if (request.kind( ) == nuraft::request_vote_request ||
            request.kind( ) == nuraft::pre_vote_request ||
            request.kind( ) == nuraft::leave_cluster_request) {
            const auto MEMBER = replica.get_srv_config(request.source( ));
            if (!MEMBER || !voting(*MEMBER) ||
                (request.kind( ) != nuraft::leave_cluster_request &&
                 !local_voting(replica))) {
                return std::nullopt;
            }
        }
        return process_wire(replica, request);
    }

    [[nodiscard]] static std::optional<v1::RaftExchangeReply> invite_standby(
        nuraft::raft_server& replica, std::span<const PeerShardVoter> roster,
        const v1::RaftExchange& request) {
        const auto LOCAL = std::ranges::find(roster, replica.get_id( ),
                                             &PeerShardVoter::voter_id);
        if (LOCAL == roster.end( ) || !LOCAL->standby ||
            request.entries_size( ) != 1 ||
            request.entries(0).kind( ) != nuraft::conf ||
            !request.entries(0).has_contents( )) {
            return std::nullopt;
        }
        const auto CONFIG = nuraft::cluster_config::deserialize(
            *detail::to_buffer(request.entries(0).contents( )));
        const auto LEADER = CONFIG->get_server(request.source( ));
        if (!LEADER || !voting(*LEADER) ||
            CONFIG->get_server(replica.get_id( )) ||
            !std::ranges::all_of(
                CONFIG->get_servers( ), [roster](const auto& member) {
                    return std::ranges::any_of(
                        roster, [&member](const auto& configured) {
                            return member->get_id( ) == configured.voter_id &&
                                   member->get_endpoint( ) ==
                                       configured.node.value;
                        });
                })) {
            return std::nullopt;
        }
        // a previous leader can fall after the invitation but before adding
        // this replica. resume the same catch-up without resetting its log.
        if (replica.is_catching_up( ) &&
            !replica.get_srv_config(replica.get_id( )) &&
            request.term( ) >= replica.get_term( )) {
            v1::RaftExchangeReply reply;
            reply.set_source(replica.get_id( ));
            reply.set_target(request.source( ));
            reply.set_kind(nuraft::join_cluster_response);
            reply.set_term(replica.get_term( ));
            reply.set_next_index(replica.get_target_committed_log_idx( ) + 1);
            reply.set_accepted(true);
            return reply;
        }
        return process_wire(replica, request);
    }

    [[nodiscard]] static std::optional<v1::RaftExchangeReply> process_wire(
        nuraft::raft_server& replica, const v1::RaftExchange& request) {
        nuraft::req_msg message(
            request.term( ), static_cast<nuraft::msg_type>(request.kind( )),
            request.source( ), request.target( ), request.last_term( ),
            request.last_index( ), request.commit_index( ));
        for (const auto& entry : request.entries( )) {
            message.log_entries( ).push_back(detail::decode_entry(entry));
        }
        const auto RESPONSE = process_req(&replica, message);
        if (!RESPONSE) {
            return std::nullopt;
        }
        v1::RaftExchangeReply wire;
        wire.set_source(RESPONSE->get_src( ));
        wire.set_target(RESPONSE->get_dst( ));
        wire.set_kind(RESPONSE->get_type( ));
        wire.set_term(RESPONSE->get_term( ));
        wire.set_next_index(RESPONSE->get_next_idx( ));
        wire.set_accepted(RESPONSE->get_accepted( ));
        wire.set_batch_hint(RESPONSE->get_next_batch_size_hint_in_bytes( ));
        if (const auto CONTEXT = RESPONSE->get_ctx( )) {
            wire.set_context(detail::bytes(*CONTEXT));
        }
        return wire;
    }
};

PeerRaftNode::PeerRaftNode(PeerRaftOptions options, const PeerTlsMaterial& tls,
                           PeerRelayOperations relays)
    : state(std::make_unique<State>(std::move(options), tls,
                                    std::move(relays))) {}

PeerRaftNode::~PeerRaftNode( ) = default;

PeerControlNode& PeerRaftNode::control( ) { return *state->control; }

std::unique_ptr<ClientSessionAdmission> PeerRaftNode::client_admission( ) {
    return make_peer_client_admission(*this, state->options.node);
}

std::optional<v1::BookingCommandResult> PeerRaftNode::submit(
    const SessionId& session, const v1::BookingCommand& command) {
    return state->route(session, command);
}

std::optional<v1::SourceCommandResult> PeerRaftNode::submit_source(
    const v1::SourceCommand& command) {
    const auto& local  = state->options.node;
    const auto  MEMBER = state->control->member(local.node_id);
    if (!MEMBER || !MEMBER->worker ||
        MEMBER->worker->incarnation != local.incarnation ||
        MEMBER->worker->state == PeerWorkerState::LEFT) {
        return std::nullopt;
    }
    v1::BookingCommand envelope;
    *envelope.mutable_source( ) = command;
    const auto SHARD =
        state->options.shards->shard(SourceId{.value = command.source_id( )});
    auto result = state->route_shard(SHARD, envelope);
    return result && result->has_source( )
               ? std::optional{std::move(*result->mutable_source( ))}
               : std::nullopt;
}

std::optional<v1::SourceCommandResult> PeerRaftNode::source_directory(
    std::size_t shard, std::optional<std::uint64_t> after) {
    const auto& local  = state->options.node;
    const auto  MEMBER = state->control->member(local.node_id);
    if (!MEMBER || !MEMBER->worker ||
        MEMBER->worker->incarnation != local.incarnation ||
        MEMBER->worker->state == PeerWorkerState::LEFT) {
        return std::nullopt;
    }
    v1::BookingCommand envelope;
    auto*              list = envelope.mutable_source( )->mutable_list( );
    if (after) {
        list->set_cursor(*after);
    }
    auto result = state->route_shard(shard, envelope);
    return result && result->has_source( )
               ? std::optional{std::move(*result->mutable_source( ))}
               : std::nullopt;
}

std::optional<v1::WorkerCommandResult> PeerRaftNode::submit_worker(
    const v1::WorkerCommand& command) {
    return state->submit_worker(command);
}

bool PeerRaftNode::refresh_workers( ) { return state->refresh_workers( ); }

CoreUpdate PeerRaftNode::enroll_worker(const PeerEndpoint& endpoint,
                                       std::uint64_t       expected_revision) {
    return state->enroll_worker(endpoint, expected_revision);
}

CoreStatus PeerRaftNode::retire_failed_worker(const NodeId&          node,
                                              const NodeIncarnation& failed,
                                              std::string_view       evidence) {
    return state->retire_failed_worker(node, failed, evidence);
}

std::optional<ClusterAuthority> PeerRaftNode::read_local_authority(
    std::size_t shard) const {
    const auto LEADER = state->confirmed_leader(shard);
    if (!LEADER) {
        return std::nullopt;
    }
    const auto       CONFIG = LEADER->get_config( );
    ClusterAuthority authority{.configuration_index = CONFIG->get_log_idx( ),
                               .members             = {}};
    authority.members.reserve(CONFIG->get_servers( ).size( ));
    for (const auto& member : CONFIG->get_servers( )) {
        authority.members.push_back({.node = {.value = member->get_endpoint( )},
                                     .voting = voting(*member)});
    }
    return authority;
}

CoreStatus PeerRaftNode::add_voter(std::size_t shard, const NodeId& standby) {
    const auto* const STANDBY = state->configured_replica(shard, standby);
    if (STANDBY == nullptr || !STANDBY->standby) {
        return CoreStatus::INVALID;
    }
    const std::scoped_lock LOCK(state->configuration_changes);
    const auto             LEADER = state->confirmed_leader(shard);
    if (!LEADER) {
        return CoreStatus::UNAVAILABLE;
    }
    const auto CONFIG = LEADER->get_config( );
    if (const auto ALREADY = CONFIG->get_server(STANDBY->voter_id)) {
        return voting(*ALREADY) ? CoreStatus::UNCHANGED : CoreStatus::BUSY;
    }
    if (std::ranges::any_of(CONFIG->get_servers( ), [](const auto& member) {
            return !voting(*member);
        })) {
        return CoreStatus::BUSY;
    }
    const nuraft::srv_config MEMBER(STANDBY->voter_id, standby.value);
    const auto               REQUEST = LEADER->add_srv(MEMBER);
    return REQUEST ? configuration_result(REQUEST->get_result_code( ))
                   : CoreStatus::OUTCOME_UNKNOWN;
}

CoreStatus PeerRaftNode::remove_voter(std::size_t shard, const NodeId& member) {
    const auto* const TARGET = state->configured_replica(shard, member);
    if (TARGET == nullptr) {
        return CoreStatus::INVALID;
    }
    const std::scoped_lock LOCK(state->configuration_changes);
    const auto             LEADER = state->confirmed_leader(shard);
    if (!LEADER) {
        return CoreStatus::UNAVAILABLE;
    }
    const auto CONFIG = LEADER->get_config( );
    if (!CONFIG->get_server(TARGET->voter_id)) {
        return CoreStatus::UNCHANGED;
    }
    if (TARGET->voter_id == LEADER->get_id( )) {
        return CoreStatus::CONFLICT;
    }
    if (std::ranges::any_of(
            CONFIG->get_servers( ), [&TARGET](const auto& item) {
                return item->get_id( ) != TARGET->voter_id && !voting(*item);
            })) {
        return CoreStatus::BUSY;
    }
    const auto REQUEST = LEADER->remove_srv(TARGET->voter_id);
    return REQUEST ? configuration_result(REQUEST->get_result_code( ))
                   : CoreStatus::OUTCOME_UNKNOWN;
}

CoreStatus PeerRaftNode::transfer_leadership(std::size_t   shard,
                                             const NodeId& successor) {
    const auto* const TARGET = state->configured_replica(shard, successor);
    if (TARGET == nullptr) {
        return CoreStatus::INVALID;
    }
    const std::scoped_lock LOCK(state->configuration_changes);
    const auto             LEADER = state->confirmed_leader(shard);
    if (!LEADER) {
        return CoreStatus::UNAVAILABLE;
    }
    const auto MEMBER = LEADER->get_srv_config(TARGET->voter_id);
    if (!MEMBER || !voting(*MEMBER)) {
        return CoreStatus::CONFLICT;
    }
    if (TARGET->voter_id == LEADER->get_id( )) {
        return CoreStatus::UNCHANGED;
    }
    const auto PEER = LEADER->get_peer_info(TARGET->voter_id);
    if (PEER.last_log_idx_ < LEADER->get_config( )->get_log_idx( )) {
        return CoreStatus::BUSY;
    }
    LEADER->yield_leadership(false, TARGET->voter_id);
    return CoreStatus::BUSY;
}

}  // namespace patchbay::transport
