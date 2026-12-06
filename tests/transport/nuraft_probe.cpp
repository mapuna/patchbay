/*
 * qualify the installed nuraft library with two independent session shards.
 * deliver raft messages through a controllable in-process queue. isolate the
 * first shard's leader, keep the other shard available, and check that the
 * first shard's successor can read and update the original booking.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <filesystem>
#include <functional>
#include <iostream>
#include <libnuraft/asio_service.hxx>
#include <libnuraft/cluster_config.hxx>
#include <libnuraft/context.hxx>
#include <libnuraft/logger.hxx>
#include <libnuraft/raft_server_handler.hxx>
#include <libnuraft/rpc_cli_factory.hxx>
#include <libnuraft/rpc_listener.hxx>
#include <libnuraft/srv_state.hxx>
#include <libnuraft/state_mgr.hxx>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "nuraft_booking_machine.hpp"
#include "raft_sqlite_storage.hpp"

namespace {

using namespace patchbay;
using namespace patchbay::transport;
using nuraft::cs_new;
using nuraft::ptr;

constexpr auto WAIT_LIMIT        = std::chrono::seconds(5);
constexpr auto RETRY             = std::chrono::milliseconds(10);
constexpr auto ELECTION_MIN_MS   = 100;
constexpr auto ELECTION_MAX_MS   = 220;
constexpr auto HEARTBEAT_MS      = 30;
constexpr auto CLIENT_TIMEOUT_MS = 350;
constexpr auto MAX_KEY_TRIES     = 100U;

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

/* create temporary storage owned by this test run. */
class ProbeDirectory {
public:
    ProbeDirectory( ) {
        std::random_device random;
        const auto         ROOT = std::filesystem::temp_directory_path( );
        while (directory.empty( )) {
            auto candidate =
                ROOT / ("patchbay-raft-" + std::to_string(random( )));
            if (std::filesystem::create_directory(candidate)) {
                directory = std::move(candidate);
            }
        }
    }

    ProbeDirectory(const ProbeDirectory&)            = delete;
    ProbeDirectory& operator=(const ProbeDirectory&) = delete;
    ProbeDirectory(ProbeDirectory&&)                 = delete;
    ProbeDirectory& operator=(ProbeDirectory&&)      = delete;
    ~ProbeDirectory( ) {
        std::error_code error;
        std::filesystem::remove_all(directory, error);
    }

    std::filesystem::path directory;
};

/* deliver on another thread so a reply cannot re-enter the sender's lock. */
class ProbeNetwork final : public nuraft::raft_server_handler {
public:
    void attach(nuraft::int32 id, ptr<nuraft::raft_server> voter) {
        const std::scoped_lock LOCK(mutex);
        voters.emplace(id, std::move(voter));
    }

    void isolate(nuraft::int32 id) {
        const std::scoped_lock LOCK(mutex);
        isolated.insert(id);
    }

    void heal(nuraft::int32 id) {
        const std::scoped_lock LOCK(mutex);
        isolated.erase(id);
    }

    void send(ptr<nuraft::req_msg> request, nuraft::rpc_handler handler) {
        const std::scoped_lock LOCK(mutex);
        queued.emplace_back([this, request = std::move(request),
                             handler = std::move(handler)]( ) mutable {
            ptr<nuraft::resp_msg>      response;
            ptr<nuraft::rpc_exception> error;
            if (const auto VOTER =
                    recipient(request->get_src( ), request->get_dst( ))) {
                response = process_req(VOTER.get( ), *request);
            }
            if (!response) {
                error = cs_new<nuraft::rpc_exception>("replica unavailable",
                                                      request);
            }
            handler(response, error);
        });
        ready.notify_one( );
    }

private:
    ptr<nuraft::raft_server> recipient(nuraft::int32 source,
                                       nuraft::int32 target) {
        const std::scoped_lock LOCK(mutex);
        const auto             VOTER = voters.find(target);
        if (isolated.contains(source) || isolated.contains(target) ||
            VOTER == voters.end( )) {
            return nullptr;
        }
        return VOTER->second;
    }

    void run(const std::stop_token& stop) {
        std::unique_lock lock(mutex);
        while (ready.wait(lock, stop, [this] { return !queued.empty( ); }) &&
               !stop.stop_requested( )) {
            auto dispatch = std::move(queued.front( ));
            queued.pop_front( );
            lock.unlock( );
            dispatch( );
            lock.lock( );
        }
    }

    std::mutex                                        mutex;
    std::condition_variable_any                       ready;
    std::map<nuraft::int32, ptr<nuraft::raft_server>> voters;
    std::set<nuraft::int32>                           isolated;
    std::deque<std::function<void( )>>                queued;
    std::jthread worker{[this](const std::stop_token& stop) { run(stop); }};
};

class ProbeClient final : public nuraft::rpc_client {
public:
    ProbeClient(ProbeNetwork& bus, std::uint64_t id)
        : network(bus), connection_id(id) {}

    void send(ptr<nuraft::req_msg>& request, nuraft::rpc_handler& handler,
              std::uint64_t) override {
        network.get( ).send(request, handler);
    }

    [[nodiscard]] std::uint64_t get_id( ) const override {
        return connection_id;
    }
    [[nodiscard]] bool is_abandoned( ) const override { return false; }

private:
    std::reference_wrapper<ProbeNetwork> network;
    std::uint64_t                        connection_id;
};

class ProbeFactory final : public nuraft::rpc_client_factory {
public:
    explicit ProbeFactory(ProbeNetwork& bus) : network(bus) {}

    ptr<nuraft::rpc_client> create_client(const std::string&) override {
        return cs_new<ProbeClient>(network.get( ), ++last_id);
    }

private:
    std::reference_wrapper<ProbeNetwork> network;
    std::atomic<std::uint64_t>           last_id{0};
};

class ProbeListener final : public nuraft::rpc_listener {
public:
    void listen(ptr<nuraft::msg_handler>&) override {}
    void stop( ) override {}
};

class ProbeShard {
public:
    ProbeShard(ProbeNetwork& network, const ptr<const PeerShardMap>& map,
               std::size_t shard, const std::filesystem::path& directory,
               RaftStorageMode  mode,
               CoordinationMode authority_mode = CoordinationMode::PEER)
        : scheduler(make_scheduler( )) {
        auto config = cs_new<nuraft::cluster_config>( );
        for (const auto& voter : map->voters(shard)) {
            config->get_servers( ).push_back(
                cs_new<nuraft::srv_config>(voter.voter_id, voter.node.value));
        }

        auto params                                 = nuraft::raft_params( );
        params.heart_beat_interval_                 = HEARTBEAT_MS;
        params.election_timeout_lower_bound_        = ELECTION_MIN_MS;
        params.election_timeout_upper_bound_        = ELECTION_MAX_MS;
        params.client_req_timeout_                  = CLIENT_TIMEOUT_MS;
        params.snapshot_distance_                   = 16;
        params.reserved_log_items_                  = 2;
        params.enable_randomized_snapshot_creation_ = false;

        ptr<nuraft::rpc_client_factory> factory = cs_new<ProbeFactory>(network);
        ptr<nuraft::delayed_task_scheduler> timer = scheduler;
        ptr<nuraft::logger>                 logger;
        for (const auto& voter : map->voters(shard)) {
            auto storage = cs_new<RaftSqliteStorage>(
                directory / (voter.node.value + ".db"), mode,
                map->cluster_id( ), shard, voter.voter_id, *config);
            ptr<nuraft::state_machine> state = cs_new<NuRaftBookingMachine>(
                map, shard, storage, authority_mode);
            ptr<nuraft::state_mgr>    manager  = storage;
            ptr<nuraft::rpc_listener> listener = cs_new<ProbeListener>( );
            // nuraft takes ownership of its context.
            // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
            auto* context = new nuraft::context(manager, state, listener,
                                                logger, factory, timer, params);
            auto  server  = cs_new<nuraft::raft_server>(context);
            network.attach(voter.voter_id, server);
            servers.push_back(std::move(server));
        }
    }

    ProbeShard(const ProbeShard&)            = delete;
    ProbeShard& operator=(const ProbeShard&) = delete;
    ProbeShard(ProbeShard&&)                 = delete;
    ProbeShard& operator=(ProbeShard&&)      = delete;
    ~ProbeShard( ) {
        for (const auto& server : servers) {
            server->shutdown( );
        }
        scheduler->stop( );
    }

    [[nodiscard]] ptr<nuraft::raft_server> leader(
        nuraft::int32 exclude = 0) const {
        const auto DEADLINE = std::chrono::steady_clock::now( ) + WAIT_LIMIT;
        while (std::chrono::steady_clock::now( ) < DEADLINE) {
            for (const auto& server : servers) {
                if (server->get_id( ) != exclude && server->is_leader( )) {
                    return server;
                }
            }
            std::this_thread::sleep_for(RETRY);
        }
        throw std::runtime_error("shard did not elect a leader");
    }

private:
    static ptr<nuraft::asio_service> make_scheduler( ) {
        nuraft::asio_service::options options;
        options.thread_pool_size_ = 2;
        return cs_new<nuraft::asio_service>(options);
    }

    ptr<nuraft::asio_service>             scheduler;
    std::vector<ptr<nuraft::raft_server>> servers;
};

SessionReservationKey key_for(const PeerShardMap& map, std::size_t shard) {
    SessionId session;
    for (unsigned int index = 0; index < MAX_KEY_TRIES; ++index) {
        session.value = "client-" + std::to_string(index);
        if (map.shard(session) == shard) {
            return {
                .session_id          = session,
                .session_generation  = {.value = 0},
                .serving_node_id     = {.value = "worker"},
                .serving_incarnation = {.value = "w1"},
                .reservation_id = {.value = "reservation-" + session.value}};
        }
    }
    throw std::runtime_error("could not find a key for shard");
}

v1::BookingCommand propose(const SessionReservationKey& key) {
    v1::BookingCommand command;
    *command.mutable_propose( )->mutable_key( ) = encode_reservation_key(key);
    return command;
}

v1::BookingCommand read(const SessionReservationKey& key) {
    v1::BookingCommand command;
    command.mutable_read( )->set_session_id(key.session_id.value);
    command.mutable_read( )->set_generation(key.session_generation.value);
    return command;
}

v1::BookingCommand observe(const PeerShardMap&          map,
                           const SessionReservationKey& key,
                           std::uint64_t revision, v1::BookingOutcome outcome) {
    v1::BookingCommand command;
    auto*              observation = command.mutable_observe( );
    observation->set_expected_revision(revision);
    auto* reply            = observation->mutable_reply( );
    *reply->mutable_key( ) = encode_reservation_key(key);
    reply->set_outcome(outcome);
    auto* identity = reply->mutable_responder( );
    identity->set_cluster_id(map.cluster_id( ));
    identity->mutable_process( )->set_node_id(key.serving_node_id.value);
    identity->mutable_process( )->set_incarnation(
        key.serving_incarnation.value);
    return command;
}

v1::BookingCommand camera_registration(const PeerShardMap& map) {
    v1::BookingCommand command;
    auto&              add = *command.mutable_source( );
    SourceId           source{.value = "camera"};
    while (map.shard(source) != 0) {
        source.value += 'a';
    }
    add.set_source_id(source.value);
    add.set_request_id("register-camera");
    add.set_register_definition(std::string(std::size_t{64} * 1024, 'a'));
    return command;
}

void start_camera_attempt(nuraft::raft_server&      leader,
                          const v1::BookingCommand& registration) {
    const auto     REGISTERED = submit_booking_command(leader, registration);
    constexpr auto APPLIED    = static_cast<std::uint32_t>(CoreStatus::APPLIED);
    if (!REGISTERED || REGISTERED->source( ).status( ) != APPLIED) {
        throw std::runtime_error("source registration did not commit");
    }
    v1::BookingCommand command;
    auto&              source = *command.mutable_source( );
    source.set_source_id(registration.source( ).source_id( ));
    source.set_request_id("assign-camera");
    source.set_expected_revision(REGISTERED->source( ).revision( ));
    source.mutable_assign( )->set_node_id("worker");
    source.mutable_assign( )->set_incarnation("w1");
    const auto ASSIGNED = submit_booking_command(leader, command);
    if (!ASSIGNED || ASSIGNED->source( ).status( ) != APPLIED) {
        throw std::runtime_error("camera assignment did not commit");
    }
    source.set_request_id("authorize-camera");
    source.set_expected_revision(ASSIGNED->source( ).revision( ));
    source.set_authorize_attempt("camera-open");
    const auto GRANTED = submit_booking_command(leader, command);
    require(GRANTED && GRANTED->source( ).status( ) == APPLIED,
            "camera grant did not commit");
}

void check_camera_attempt(nuraft::raft_server&      leader,
                          const v1::BookingCommand& registration) {
    v1::BookingCommand command;
    command.mutable_source( )->set_source_id(
        registration.source( ).source_id( ));
    command.mutable_source( )->set_read(true);
    const auto CAMERA = submit_booking_command(leader, command);
    require(CAMERA && CAMERA->source( ).has_source( ) &&
                CAMERA->source( ).source( ).attempt( ).attempt_id( ) ==
                    "camera-open" &&
                !CAMERA->source( ).source( ).has_observation( ),
            "successor failed to retain the unresolved camera attempt");
}

v1::BookingCommand worker_join(std::string_view incarnation) {
    v1::BookingCommand command;
    auto&              worker = *command.mutable_worker( );
    worker.mutable_process( )->set_node_id("worker");
    worker.mutable_process( )->set_incarnation(incarnation);
    worker.set_join(true);
    return command;
}

bool worker_decision(nuraft::raft_server&      leader,
                     const v1::BookingCommand& command, CoreStatus expected) {
    const auto RESULT = submit_booking_command(leader, command);
    return RESULT && RESULT->has_worker( ) &&
           RESULT->worker( ).status( ) == static_cast<std::uint32_t>(expected);
}

void check_worker_recovery(nuraft::raft_server& leader) {
    const auto FIRST  = worker_join("first");
    const auto SECOND = worker_join("second");
    require(worker_decision(leader, FIRST, CoreStatus::APPLIED) &&
                worker_decision(leader, SECOND, CoreStatus::CONFLICT),
            "an active worker did not prevent a concurrent incarnation");
    auto retire = FIRST;
    retire.mutable_worker( )->set_retire_failed_evidence(
        "fixture process exit");
    require(worker_decision(leader, retire, CoreStatus::APPLIED) &&
                worker_decision(leader, SECOND, CoreStatus::APPLIED) &&
                worker_decision(leader, retire, CoreStatus::UNCHANGED) &&
                worker_decision(leader, FIRST, CoreStatus::CONFLICT),
            "failed process retirement was not exact or retryable");
}

void check_replication( ) {
    const auto LAYOUT = std::make_shared<const PeerShardMap>(
        "raft-probe", std::vector<PeerShardVoters>{
                          {{{.value = "first-a"}, 1},
                           {{.value = "first-b"}, 2},
                           {{.value = "first-c"}, 3}},
                          {{{.value = "second-a"}, 4},
                           {{.value = "second-b"}, 5},
                           {{.value = "second-c"}, 6}},
                      });
    const ProbeDirectory DIRECTORY;
    const auto           KEY       = key_for(*LAYOUT, 0);
    const auto           OTHER_KEY = key_for(*LAYOUT, 1);
    const auto           CAMERA    = camera_registration(*LAYOUT);
    {
        ProbeNetwork     network;
        const ProbeShard FIRST(network, LAYOUT, 0, DIRECTORY.directory,
                               RaftStorageMode::CREATE);
        const ProbeShard SECOND(network, LAYOUT, 1, DIRECTORY.directory,
                                RaftStorageMode::CREATE);
        const auto       LEADER = FIRST.leader( );
        const auto       OTHER  = SECOND.leader( );
        const auto ACCEPTED     = submit_booking_command(*LEADER, propose(KEY));
        require(ACCEPTED && ACCEPTED->has_record( ) &&
                    decode_reservation_key(ACCEPTED->record( ).key( )) == KEY,
                "initial booking did not commit");
        const auto PENDING = submit_booking_command(
            *LEADER, observe(*LAYOUT, KEY, 0, v1::BOOKING_OUTCOME_PENDING));
        require(
            PENDING && PENDING->has_record( ) &&
                PENDING->record( ).outcome( ) == v1::BOOKING_OUTCOME_PENDING,
            "the first destination reply did not commit");
        start_camera_attempt(*LEADER, CAMERA);
        check_worker_recovery(*LEADER);

        network.isolate(LEADER->get_id( ));
        require(!submit_booking_command(*LEADER, read(KEY)),
                "isolated leader answered a quorum read");
        const auto SUCCESSOR = FIRST.leader(LEADER->get_id( ));
        check_camera_attempt(*SUCCESSOR, CAMERA);
        const auto RECOVERED = submit_booking_command(*SUCCESSOR, read(KEY));
        require(
            RECOVERED && RECOVERED->has_record( ) &&
                decode_reservation_key(RECOVERED->record( ).key( )) == KEY &&
                RECOVERED->record( ).outcome( ) == v1::BOOKING_OUTCOME_PENDING,
            "successor did not recover the committed booking");
        if (!RECOVERED) {
            throw std::runtime_error("missing committed record revision");
        }
        const auto BOUND = submit_booking_command(
            *SUCCESSOR, observe(*LAYOUT, KEY, RECOVERED->record( ).revision( ),
                                v1::BOOKING_OUTCOME_BOUND));
        require(BOUND && BOUND->has_record( ) &&
                    BOUND->record( ).outcome( ) == v1::BOOKING_OUTCOME_BOUND,
                "the successor did not commit the bind");
        const auto ISOLATED = LEADER->get_id( );
        for (unsigned int command = 0; command < 32; ++command) {
            require(submit_booking_command(*SUCCESSOR, read(KEY)).has_value( ),
                    "could not fill a checkpoint interval");
        }
        const auto SNAPSHOT = SUCCESSOR->get_last_snapshot_idx( );
        require(SNAPSHOT > LEADER->get_committed_log_idx( ) + 2,
                "the leader did not checkpoint beyond the lagging replica");
        network.heal(ISOLATED);
        const auto DEADLINE = std::chrono::steady_clock::now( ) + WAIT_LIMIT;
        while (LEADER->get_last_snapshot_idx( ) == 0 &&
               std::chrono::steady_clock::now( ) < DEADLINE) {
            std::this_thread::sleep_for(RETRY);
        }
        require(LEADER->get_last_snapshot_idx( ) >= SNAPSHOT,
                "lagging voter did not install its checkpoint");
        network.isolate(ISOLATED);
        require(!submit_booking_command(*SUCCESSOR, read(OTHER_KEY)),
                "the first shard handled a key assigned to the second");

        network.isolate(SUCCESSOR->get_id( ));
        require(!submit_booking_command(*SUCCESSOR, read(KEY)),
                "shard answered after losing its quorum");
        require(submit_booking_command(*OTHER, propose(OTHER_KEY)).has_value( ),
                "the unrelated session shard stopped");
    }
    {
        ProbeNetwork     healed;
        const ProbeShard FIRST(healed, LAYOUT, 0, DIRECTORY.directory,
                               RaftStorageMode::REOPEN);
        const auto       RECOVERED =
            submit_booking_command(*FIRST.leader( ), read(KEY));
        require(
            RECOVERED && RECOVERED->has_record( ) &&
                decode_reservation_key(RECOVERED->record( ).key( )) == KEY &&
                RECOVERED->record( ).outcome( ) == v1::BOOKING_OUTCOME_BOUND,
            "the restarted shard lost a committed booking");
        check_camera_attempt(*FIRST.leader( ), CAMERA);
        require(
            worker_decision(*FIRST.leader( ), worker_join("first"),
                            CoreStatus::CONFLICT) &&
                worker_decision(*FIRST.leader( ), worker_join("second"),
                                CoreStatus::UNCHANGED),
            "the restored worker directory permitted a retired incarnation");
        const auto REPLAY = submit_booking_command(*FIRST.leader( ), CAMERA);
        require(REPLAY && REPLAY->source( ).status( ) ==
                              static_cast<std::uint32_t>(CoreStatus::APPLIED),
                "the restarted shard lost a source request result");
    }
}

void check_coordinator_recovery( ) {
    const auto LAYOUT = std::make_shared<const PeerShardMap>(
        "coordinator-probe",
        std::vector<PeerShardVoters>{
            {{{.value = "a"}, 1}, {{.value = "b"}, 2}, {{.value = "c"}, 3}}});
    const auto           CAMERA = camera_registration(*LAYOUT);
    const ProbeDirectory DIRECTORY;
    ProbeNetwork         network;
    const ProbeShard     COORDINATOR(network, LAYOUT, 0, DIRECTORY.directory,
                                     RaftStorageMode::CREATE,
                                     CoordinationMode::COORDINATOR);
    const auto           LEADER = COORDINATOR.leader( );
    start_camera_attempt(*LEADER, CAMERA);
    network.isolate(LEADER->get_id( ));
    require(!submit_booking_command(*LEADER, CAMERA),
            "old coordinator reached a decision without quorum");
    const auto SUCCESSOR = COORDINATOR.leader(LEADER->get_id( ));
    check_camera_attempt(*SUCCESSOR, CAMERA);
}

}  // namespace

int main( ) {
    try {
        check_replication( );
        check_coordinator_recovery( );
        std::cout << "NuRaft passed shard isolation, snapshot recovery and "
                     "coordinator failover\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what( ) << '\n';
        return 1;
    }
}
