/*
 * run three durable session-shard voters as separate compose services.
 * submit a booking through the voter that can commit it, reserve the slot
 * at the named remote worker, and record its result through raft.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
#include <optional>
#include <patchbay/cluster.hpp>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <variant>
#include <vector>

#include "peer_raft_node.hpp"
#include "session_booking_wire.hpp"
#include "test_tls_material.hpp"

namespace {

using namespace patchbay;
using namespace patchbay::transport;

constexpr auto         CLUSTER             = "peer-raft-compose";
constexpr auto         TIMEOUT             = std::chrono::seconds(2);
constexpr auto         WAIT_LIMIT          = std::chrono::seconds(20);
constexpr auto         RETRY_DELAY         = std::chrono::milliseconds(50);
constexpr auto         CAMERA_CHUNK_DELAY  = std::chrono::milliseconds(25);
constexpr auto         RELAY_WAIT          = std::chrono::milliseconds(100);
constexpr auto         PORT                = "50102";
constexpr unsigned int CHECKPOINT_INTERVAL = 150;
const std::array NAMES{"raft-alpha", "raft-beta", "raft-gamma", "raft-ingress"};
constexpr auto   STANDBY          = "raft-delta";
constexpr auto   RESTART          = "raft-restart";
constexpr auto   ENROLLED         = "raft-enrolled";
constexpr std::size_t VOTER_COUNT = 3;
constexpr std::size_t DESTINATION = 1;
const SourceId        CAMERA{.value = "camera"};
const SourceId MAINTENANCE_COMPLETE{.value = "voter-replacement-complete"};
const SubscriptionTarget    PREVIEW{.source_id      = CAMERA,
                                    .representation = {.value = "preview"}};
const SessionReservationKey BOOKING{
    .session_id          = {.value = "alice"},
    .session_generation  = {.value = 0},
    .serving_node_id     = {.value = NAMES.at(DESTINATION)},
    .serving_incarnation = {.value = "first"},
    .reservation_id      = {.value = "alice-raft-booking"},
};

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

NodeRegistration registration(std::string_view name) {
    return {.cluster_id    = CLUSTER,
            .mode          = CoordinationMode::PEER,
            .node_id       = {.value = std::string(name)},
            .incarnation   = {.value = "first"},
            .session_limit = 2};
}

std::string endpoint(std::string_view name) {
    return std::string(name) + ":" + PORT;
}

std::unique_ptr<PeerRaftNode> make_node(std::string_view       voter,
                                        const PeerTlsMaterial& material) {
    std::vector<PeerEndpoint> endpoints;
    PeerShardVoters           voters;
    for (std::size_t index = 0; index < NAMES.size( ); ++index) {
        const auto* name = NAMES.at(index);
        endpoints.push_back({.node            = {.value = name},
                             .address         = endpoint(name),
                             .certificate_dns = name});
        if (index < VOTER_COUNT) {
            voters.push_back(
                {.node     = {.value = name},
                 .voter_id = static_cast<std::int32_t>(index + 1)});
        }
    }
    const auto LAYOUT = std::make_shared<const PeerShardMap>(
        CLUSTER, std::vector<PeerShardVoters>{voters});
    auto node = std::make_unique<PeerRaftNode>(
        PeerRaftOptions{
            .node              = registration(voter),
            .listener          = endpoint("0.0.0.0"),
            .peers             = endpoints,
            .shards            = LAYOUT,
            .storage_directory = "/raft",
            .storage_mode      = RaftStorageMode::CREATE,
        },
        material);
    for (const auto& peer : endpoints) {
        require(node->control( ).apply_worker(
                    peer.node, {.incarnation = {.value = "first"},
                                .revision    = 1}) == CoreStatus::APPLIED,
                "could not apply the fixture worker membership");
        if (peer.node.value != NAMES.back( )) {
            require(node->control( ).apply_voter(
                        peer.node, {.incarnation = {.value = "first"},
                                    .revision    = 1}) == CoreStatus::APPLIED,
                    "could not apply the fixture voter incarnation");
        }
        if (peer.node.value != NAMES.at(DESTINATION) &&
            peer.node.value != NAMES.back( )) {
            require(node->control( ).apply_worker(
                        peer.node, {.incarnation = {.value = "first"},
                                    .revision    = 2,
                                    .state       = PeerWorkerState::LEFT}) ==
                        CoreStatus::APPLIED,
                    "could not retire the fixture's worker role");
        }
    }
    return node;
}

SessionAdmissionTicket reserve(ClientSessionAdmission&        admission,
                               const SessionAdmissionRequest& request) {
    const auto DEADLINE = std::chrono::steady_clock::now( ) + WAIT_LIMIT;
    while (std::chrono::steady_clock::now( ) < DEADLINE) {
        auto result = admission.reserve_session(request);
        if (const auto* ticket = std::get_if<SessionAdmissionTicket>(&result)) {
            return *ticket;
        }
        std::this_thread::sleep_for(RETRY_DELAY);
    }
    throw std::runtime_error("host could not reserve through the peer shard");
}

bool applied(CoreStatus status) {
    return status == CoreStatus::APPLIED || status == CoreStatus::UNCHANGED;
}

template <typename Predicate>
void wait_for(const Predicate& done, std::string_view message) {
    const auto DEADLINE = std::chrono::steady_clock::now( ) + WAIT_LIMIT;
    while (std::chrono::steady_clock::now( ) < DEADLINE) {
        if (done( )) {
            return;
        }
        std::this_thread::sleep_for(RETRY_DELAY);
    }
    throw std::runtime_error(std::string(message));
}

class Camera final : public SourceAcquisitionAdapter {
public:
    [[nodiscard]] UpstreamObservation acquire(
        const UpstreamAttempt& attempt) override {
        return {.attempt = attempt,
                .outcome = UpstreamReady{
                    .stream_instance_id = {.value = "camera-live"}}};
    }
    [[nodiscard]] UpstreamObservation retire(
        const UpstreamAttempt& attempt) override {
        return {
            .attempt = attempt,
            .outcome = UpstreamInactive{.evidence_reference = "camera-closed"}};
    }
    [[nodiscard]] UpstreamObservation inspect_attempt(
        const UpstreamAttempt& attempt) override {
        return acquire(attempt);
    }
};

class CameraReader final : public ClusterRelayReader {
public:
    [[nodiscard]] std::optional<std::string> next(
        const ClusterRelayCancelled& cancelled) override {
        std::this_thread::sleep_for(CAMERA_CHUNK_DELAY);
        return cancelled( ) ? std::nullopt
                            : std::optional<std::string>{"camera-preview"};
    }
};

std::unique_ptr<ClusterCore> make_cluster(std::string_view       name,
                                          CoordinationMode       mode,
                                          const PeerTlsMaterial& material,
                                          std::string incarnation = "first") {
    const bool        PEER          = mode == CoordinationMode::PEER;
    const auto* const CLUSTER_PORT  = PEER ? ":50103" : ":50104";
    const auto* const RECOVERY_PORT = PEER ? ":50105" : ":50106";
    auto              local         = registration(name);
    local.mode                      = mode;
    local.cluster_id        = PEER ? "public-peer" : "public-coordinator";
    local.incarnation.value = std::move(incarnation);
    std::vector<ClusterEndpoint> endpoints;
    std::vector<ClusterVoter>    voters;
    const std::array PUBLIC_NAMES{NAMES.at(0),   NAMES.at(1), NAMES.at(2),
                                  NAMES.back( ), STANDBY,     RESTART};
    for (std::size_t index = 0; index < PUBLIC_NAMES.size( ); ++index) {
        const NodeId NODE{.value = PUBLIC_NAMES.at(index)};
        const bool   VOTER = index < VOTER_COUNT || NODE.value == STANDBY;
        endpoints.push_back(
            {.node    = NODE,
             .address = NODE.value +
                        (NODE.value == RESTART ? RECOVERY_PORT : CLUSTER_PORT),
             .certificate_dns   = NODE.value,
             .voter_incarnation = VOTER ? std::optional{NodeIncarnation{
                                              .value = "durable-replica"}}
                                        : std::nullopt});
        if (VOTER) {
            voters.push_back({.node    = NODE,
                              .id      = static_cast<std::int32_t>(index + 1),
                              .standby = NODE.value == STANDBY});
        }
    }
    const auto DIRECTORY = std::filesystem::path("/raft") / local.cluster_id;
    if (name != NAMES.back( ) && name != RESTART) {
        std::filesystem::create_directories(DIRECTORY);
    }
    return std::make_unique<ClusterCore>(
        ClusterOptions{
            .local    = local,
            .listener = std::string("0.0.0.0") +
                        (name == RESTART ? RECOVERY_PORT : CLUSTER_PORT),
            .endpoints         = endpoints,
            .shards            = std::vector(PEER ? 2U : 1U, voters),
            .storage_directory = DIRECTORY,
            .storage           = ClusterStorage::CREATE,
            .seeds             = {}},
        ClusterTls{.trusted_roots     = material.trusted_roots,
                   .private_key       = material.private_key,
                   .certificate_chain = material.certificate_chain},
        ClusterRelayHost{
            .allowed =
                [](const ClusterRelayRequest& request) {
                    return request.stream.assignment.source_id == CAMERA &&
                           request.representation == PREVIEW.representation &&
                           request.receiver.value == NAMES.back( );
                },
            .open =
                [](const ClusterRelayRequest&) {
                    return std::make_unique<CameraReader>( );
                }});
}

void join_cluster(ClusterCore& core) {
    wait_for([&core] { return applied(core.join_node( )); },
             "worker enrollment did not commit");
}

std::unique_ptr<ClientSessionBinding> hold_recovery_session(
    ClusterCore& core, std::string request, std::uint64_t generation) {
    const auto                    ADMISSION = core.client_admission( );
    const SessionAdmissionRequest BOOK{
        .request_id     = std::move(request),
        .connection     = {.session_id = {.value = "worker-exit-viewer"},
                           .generation = {.value = generation}},
        .eligible_nodes = std::vector<NodeId>{{.value = RESTART}}};
    const auto TICKET  = reserve(*ADMISSION, BOOK);
    auto       binding = ADMISSION->prepare_connection(BOOK.connection);
    require(
        binding && binding->bind_session(TICKET) == SessionBindResult::BOUND,
        "recovery worker failed to bind the expected session generation");
    return binding;
}

void publish_camera(ClusterCore&     owner,
                    std::string_view owner_name = NAMES.at(DESTINATION)) {
    join_cluster(owner);
    CoreUpdate registered;
    wait_for(
        [&] {
            registered = owner.register_source(CAMERA, "register-camera",
                                               "camera-catalog");
            return applied(registered.status);
        },
        "could not register camera");
    const std::array ELIGIBLE{NodeId{.value = std::string(owner_name)}};
    std::optional<ClusterSourceOwner> chosen;
    wait_for(
        [&] {
            chosen = owner.choose_source_owner(CAMERA, ELIGIBLE);
            return chosen.has_value( );
        },
        "could not choose the camera owner");
    if (!chosen) {
        throw std::runtime_error("missing selected camera owner");
    }
    const auto ASSIGNED = owner.assign_source(
        CAMERA, "assign-camera", registered.revision, chosen.value( ));
    require(applied(ASSIGNED.status), "could not assign camera");
    const auto GRANT =
        owner.authorize_attempt(CAMERA, "authorize-camera", ASSIGNED.revision,
                                {.value = "camera-open"});
    if (!GRANT.attempt) {
        throw std::runtime_error("could not authorize the camera attempt");
    }
    Camera     camera;
    const auto OBSERVED = owner.dispatch_source(
        camera, ClusterSourceOperation::ACQUIRE, GRANT.attempt.value( ),
        "dispatch-camera", GRANT.update.revision);
    require(OBSERVED && OBSERVED->source_revision &&
                applied(owner
                            .record_observation(*OBSERVED, "ready-camera",
                                                *OBSERVED->source_revision)
                            .status),
            "could not publish the ready camera");
    require(owner.resolve_route(PREVIEW).kind == SubscriptionRouteKind::LOCAL,
            "camera owner could not resolve the local route");
}

std::string enrollment_port(CoordinationMode mode, bool seed) {
    if (mode == CoordinationMode::PEER) {
        return seed ? "50115" : "50117";
    }
    return seed ? "50116" : "50118";
}

NodeRegistration enrollment_registration(CoordinationMode mode, bool seed) {
    auto local       = registration(seed ? NAMES.back( ) : ENROLLED);
    local.mode       = mode;
    local.cluster_id = mode == CoordinationMode::PEER
                           ? "enrollment-peer"
                           : "enrollment-coordinator";
    return local;
}

std::unique_ptr<ClusterCore> make_enrollment_cluster(
    CoordinationMode mode, bool seed, const PeerTlsMaterial& material) {
    ClusterOptions options{
        .local              = enrollment_registration(mode, seed),
        .listener           = "0.0.0.0:" + enrollment_port(mode, seed),
        .endpoints          = { },
        .shards             = { },
        .storage_directory  = { },
        .rpc_timeout        = std::chrono::milliseconds(750),
        .relay_queue_chunks = 128,
        .seeds              = { },
    };
    const NodeId SEED{.value = NAMES.back( )};
    const auto   ADDRESS = SEED.value + ":" + enrollment_port(mode, true);
    if (seed) {
        options.endpoints.push_back({.node              = SEED,
                                     .address           = ADDRESS,
                                     .certificate_dns   = SEED.value,
                                     .voter_incarnation = NodeIncarnation{
                                         .value = "enrollment-replica"}});
        options.shards.assign(mode == CoordinationMode::PEER ? 2U : 1U,
                              {{.node = SEED, .id = 1}});
        options.storage = ClusterStorage::CREATE;
        options.storage_directory =
            std::filesystem::path("/raft") / options.local.cluster_id;
        std::filesystem::create_directories(options.storage_directory);
    } else {
        options.seeds = {
            {.node            = SEED,
             .address         = SEED.value + ":1",
             .certificate_dns = SEED.value},
            {.node = SEED, .address = ADDRESS, .certificate_dns = SEED.value}};
    }
    return std::make_unique<ClusterCore>(
        options,
        ClusterTls{.trusted_roots     = material.trusted_roots,
                   .private_key       = material.private_key,
                   .certificate_chain = material.certificate_chain},
        ClusterRelayHost{
            .allowed =
                [](const ClusterRelayRequest& request) {
                    return request.stream.assignment.source_id == CAMERA &&
                           request.representation == PREVIEW.representation &&
                           request.receiver.value == NAMES.back( );
                },
            .open =
                [](const ClusterRelayRequest&) {
                    return std::make_unique<CameraReader>( );
                }});
}

void serve_enrolled_worker(const PeerTlsMaterial& material) {
    std::array<std::unique_ptr<ClusterCore>, 2> workers;
    const std::array                            MODES{CoordinationMode::PEER,
                           CoordinationMode::COORDINATOR};
    const auto                                  DEADLINE =
        std::chrono::steady_clock::now( ) + std::chrono::minutes(2);
    for (std::size_t index = 0; index < MODES.size( ); ++index) {
        while (!workers.at(index)) {
            try {
                workers.at(index) =
                    make_enrollment_cluster(MODES.at(index), false, material);
            } catch (const std::runtime_error&) {
                if (std::chrono::steady_clock::now( ) >= DEADLINE) {
                    throw;
                }
                std::this_thread::sleep_for(RETRY_DELAY);
            }
        }
        publish_camera(*workers.at(index), ENROLLED);
        std::cout << "Seed-only worker joined and published the test camera in "
                  << (MODES.at(index) == CoordinationMode::PEER ? "peer"
                                                                : "coordinator")
                  << " mode\n"
                  << std::flush;
    }
    for (;;) {
        std::this_thread::sleep_for(std::chrono::hours(1));
    }
}

void check_enrollment(ClusterCore& core, CoordinationMode mode,
                      const PeerTlsMaterial& worker_tls) {
    join_cluster(core);
    const NodeId            SEED{.value = NAMES.back( )};
    const NodeId            WORKER{.value = ENROLLED};
    const PeerControlClient BOOTSTRAP(
        SEED.value + ":" + enrollment_port(mode, true),
        enrollment_registration(mode, false),
        {.cluster_id      = enrollment_registration(mode, false).cluster_id,
         .mode            = mode,
         .node_id         = SEED,
         .certificate_dns = SEED.value},
        worker_tls, TIMEOUT);
    require(!BOOTSTRAP.bootstrap( ),
            "an unenrolled worker received bootstrap configuration");
    ClusterEndpoint endpoint{
        .node            = WORKER,
        .address         = WORKER.value + ":" + enrollment_port(mode, false),
        .certificate_dns = WORKER.value};
    auto conflict            = endpoint;
    conflict.certificate_dns = SEED.value;
    require(core.enroll_worker(conflict, 0).status == CoreStatus::CONFLICT,
            "enrollment accepted a configured voter's certificate name");
    auto invalid    = endpoint;
    invalid.address = "invalid address";
    require(core.enroll_worker(invalid, 0).status == CoreStatus::INVALID,
            "enrollment accepted a malformed dial address");
    const auto ENROLLED_RESULT = core.enroll_worker(endpoint, 0);
    require(ENROLLED_RESULT.status == CoreStatus::APPLIED &&
                ENROLLED_RESULT.revision > 0,
            "operator could not enroll the worker");
    require(core.read_worker_enrollment(WORKER).has_value( ),
            "authority could not apply its committed enrollment");
    wait_for([&] { return BOOTSTRAP.bootstrap( ).has_value( ); },
             "seed never confirmed the enrolled identity");
    const PeerControlClient WRONG_SEED(
        SEED.value + ":" + enrollment_port(mode, true),
        enrollment_registration(mode, false),
        {.cluster_id      = enrollment_registration(mode, false).cluster_id,
         .mode            = mode,
         .node_id         = SEED,
         .certificate_dns = "wrong-seed"},
        worker_tls, TIMEOUT);
    require(!WRONG_SEED.bootstrap( ),
            "bootstrap accepted a different seed certificate name");
    wait_for(
        [&] {
            return core.resolve_route(PREVIEW).kind ==
                   SubscriptionRouteKind::REMOTE;
        },
        "seed-only worker never joined and published its camera");

    const auto              ADMISSION = core.client_admission( );
    SessionAdmissionRequest request{
        .request_id     = "dynamic-first",
        .connection     = {.session_id = {.value = "dynamic-first"}},
        .eligible_nodes = std::vector<NodeId>{WORKER}};
    const auto FIRST = reserve(*ADMISSION, request);
    require(
        FIRST.serving_node_id == WORKER &&
            ADMISSION->cancel_session(FIRST) == SessionCancelResult::CANCELLED,
        "seed-only worker did not serve its first slot");

    const SessionAdmissionRequest VIEWER_REQUEST{
        .request_id     = "dynamic-viewer",
        .connection     = {.session_id = {.value = "dynamic-viewer"}},
        .eligible_nodes = std::vector<NodeId>{SEED}};
    const auto VIEWER = reserve(*ADMISSION, VIEWER_REQUEST);
    auto binding = ADMISSION->prepare_connection(VIEWER_REQUEST.connection);
    require(binding &&
                binding->bind_session(VIEWER) == SessionBindResult::BOUND &&
                core.set_subscriptions(VIEWER, 0, std::array{PREVIEW}).status ==
                    CoreStatus::APPLIED,
            "viewer could not subscribe to the enrolled source owner");
    auto relay = core.subscribe_relay(VIEWER, PREVIEW);
    require(relay && relay->read(TIMEOUT).chunk != nullptr,
            "seed-only worker did not open its camera relay");

    auto unavailable    = endpoint;
    unavailable.address = "127.0.0.1:1";
    const auto MOVED =
        core.enroll_worker(unavailable, ENROLLED_RESULT.revision);
    require(MOVED.status == CoreStatus::APPLIED,
            "could not change worker address");
    const auto CURRENT = core.read_worker_enrollment(WORKER);
    require(CURRENT && CURRENT->revision == MOVED.revision &&
                CURRENT->endpoint.address == unavailable.address,
            "worker directory did not apply the new endpoint");
    const auto STALE = core.enroll_worker(endpoint, ENROLLED_RESULT.revision);
    require(STALE.status == CoreStatus::STALE_REVISION &&
                STALE.revision == MOVED.revision,
            "stale address update was not fenced");
    request.request_id                  = "dynamic-unavailable";
    request.connection.session_id.value = "dynamic-unavailable";
    const auto UNAVAILABLE              = ADMISSION->reserve_session(request);
    require(std::holds_alternative<SessionReserveFailure>(UNAVAILABLE),
            "the old dialer accepted a fresh request after an address change");
    require(
        relay->read(TIMEOUT).chunk != nullptr,
        "replacing the cached dialer interrupted the existing camera relay");

    endpoint.address = "raft-enrolled-alt:" + enrollment_port(mode, false);
    require(core.enroll_worker(endpoint, MOVED.revision).status ==
                    CoreStatus::APPLIED &&
                core.read_worker_enrollment(WORKER).has_value( ),
            "could not restore the worker at its alternate address");
    request.request_id                  = "dynamic-restored";
    request.connection.session_id.value = "dynamic-restored";
    const auto RESTORED                 = reserve(*ADMISSION, request);
    require(RESTORED.serving_incarnation == FIRST.serving_incarnation &&
                ADMISSION->cancel_session(RESTORED) ==
                    SessionCancelResult::CANCELLED,
            "address change did not preserve the live worker incarnation");

    relay->close( );
    relay = core.subscribe_relay(VIEWER, PREVIEW);
    require(relay && relay->read(TIMEOUT).chunk != nullptr,
            "seed-only worker did not relay from its changed address");
    std::cout << (mode == CoordinationMode::PEER ? "Peer" : "Coordinator")
              << " dynamic enrollment, address change and live relay retention "
                 "passed\n";
}

void run_enrollment(const PeerTlsMaterial& material,
                    const PeerTlsMaterial& worker_tls) {
    const auto PEER =
        make_enrollment_cluster(CoordinationMode::PEER, true, material);
    const auto COORDINATOR =
        make_enrollment_cluster(CoordinationMode::COORDINATOR, true, material);
    check_enrollment(*PEER, CoordinationMode::PEER, worker_tls);
    check_enrollment(*COORDINATOR, CoordinationMode::COORDINATOR, worker_tls);
}

std::jthread start_camera_retirement(ClusterCore& owner) {
    return std::jthread([&owner](const std::stop_token& stop) {
        Camera                             camera;
        std::optional<std::uint64_t>       dispatch_revision;
        std::optional<UpstreamObservation> observation;
        while (!stop.stop_requested( )) {
            const auto SOURCE = owner.read_source(CAMERA);
            if (SOURCE && SOURCE->removed) {
                return;
            }
            if (SOURCE && SOURCE->retiring && SOURCE->attempt) {
                if (!dispatch_revision) {
                    dispatch_revision = SOURCE->revision;
                }
                if (!observation) {
                    observation = owner.dispatch_source(
                        camera, ClusterSourceOperation::RETIRE,
                        *SOURCE->attempt, "dispatch-retirement",
                        *dispatch_revision);
                }
                if (observation && observation->source_revision) {
                    static_cast<void>(owner.record_observation(
                        *observation, "record-retirement",
                        *observation->source_revision));
                }
            }
            std::this_thread::sleep_for(RETRY_DELAY);
        }
    });
}

void check_public_cluster(const PeerTlsMaterial& material,
                          const PeerTlsMaterial& restart_material,
                          CoordinationMode       mode) {
    const auto CORE = make_cluster(NAMES.back( ), mode, material);
    join_cluster(*CORE);
    const auto REPLACEMENT =
        make_cluster(RESTART, mode, restart_material, "second");
    wait_for(
        [&REPLACEMENT] {
            return REPLACEMENT->join_node( ) == CoreStatus::CONFLICT;
        },
        "replacement joined before the old worker was retired");
    wait_for(
        [&CORE] {
            return CORE->resolve_route(PREVIEW).kind ==
                   SubscriptionRouteKind::REMOTE;
        },
        "source was never ready on the remote worker");
    const auto DIRECTORY = CORE->read_source_directory( );
    if (!DIRECTORY || DIRECTORY->entries.size( ) != 1 ||
        DIRECTORY->entries.front( ).id != CAMERA) {
        throw std::runtime_error("source directory did not return camera");
    }
    const auto& cursor = DIRECTORY->cursor;
    const auto  DELTA  = CORE->read_source_directory(cursor);
    require(DELTA && DELTA->entries.empty( ),
            "unchanged directory returned a delta");
    const auto SOURCE = CORE->read_source(CAMERA);
    if (!SOURCE || !SOURCE->attempt) {
        throw std::runtime_error("remote reader did not recover the attempt");
    }
    const auto SOURCE_REVISION = SOURCE->revision;
    const auto PLACEMENTS      = CORE->plan_source_placements(
        [](const SourceId&) {
            return std::vector<NodeId>{{.value = NAMES.back( )}};
        },
        1);
    require(PLACEMENTS && PLACEMENTS->size( ) == 1 &&
                PLACEMENTS->front( ).owner.node.value == NAMES.back( ),
            "source planner did not replace the no-longer-eligible owner");
    const auto REPLAY =
        CORE->register_source(CAMERA, "register-camera", "camera-catalog");
    require(REPLAY.status == CoreStatus::APPLIED &&
                REPLAY.revision < SOURCE_REVISION &&
                CORE->register_source(CAMERA, "register-camera",
                                      "different-catalog")
                        .status == CoreStatus::CONFLICT,
            "source mutation did not replay its original result");
    const auto                    ADMISSION = CORE->client_admission( );
    const SessionAdmissionRequest REQUEST{
        .request_id     = "public-viewer-request",
        .connection     = {.session_id = {.value = "public-viewer"},
                           .generation = {.value = 0}},
        .eligible_nodes = std::vector<NodeId>{{.value = NAMES.back( )}}};
    const auto TICKET  = reserve(*ADMISSION, REQUEST);
    auto       binding = ADMISSION->prepare_connection(REQUEST.connection);
    require(
        binding && binding->bind_session(TICKET) == SessionBindResult::BOUND,
        "public cluster failed to bind its local viewer");
    const std::array TARGETS{PREVIEW};
    require(CORE->set_subscriptions(TICKET, 0, TARGETS).status ==
                CoreStatus::APPLIED,
            "bound viewer could not subscribe");
    const auto DEMAND = CORE->read_peer_demand( );
    require(DEMAND.size( ) == 1 && DEMAND.front( ).subscribers == 1,
            "bound viewer did not contribute shared feed demand");
    std::unique_ptr<ClusterRelaySubscription> relay;
    wait_for(
        [&] {
            if (!relay) {
                relay = CORE->subscribe_relay(TICKET, PREVIEW);
            }
            if (!relay) {
                return false;
            }
            const auto READ = relay->read(RELAY_WAIT);
            if (READ.state != ClusterRelayState::RECEIVING && !READ.chunk) {
                relay.reset( );
            }
            return READ.chunk && *READ.chunk == "camera-preview";
        },
        "camera relay did not deliver bytes");
    // the standby will need a checkpoint when it joins the compacted shard.
    for (unsigned int entry = 0; entry < CHECKPOINT_INTERVAL; ++entry) {
        require(applied(CORE->join_node( )),
                "could not advance the authority checkpoint");
    }
    require(
        applied(CORE->remove_source(CAMERA, "remove-camera", SOURCE_REVISION)
                    .status),
        "could not request camera retirement");
    require(!relay->read(RETRY_DELAY).chunk,
            "retiring stream still produced a relay chunk");
    wait_for(
        [&CORE, &cursor] {
            const auto REMOVED = CORE->read_source_directory(cursor);
            return REMOVED &&
                   std::ranges::any_of(REMOVED->entries, [](const auto& entry) {
                       return entry.id == CAMERA && entry.source.removed;
                   });
        },
        "the source directory did not publish the retired camera tombstone");
    join_cluster(*REPLACEMENT);
    const auto REPLACEMENT_BINDING =
        hold_recovery_session(*REPLACEMENT, "after-worker-exit", 2);
    wait_for(
        [&CORE] {
            return CORE->read_source(MAINTENANCE_COMPLETE).has_value( );
        },
        "standby promotion, transfer or removal did not commit");
    require(
        applied(CORE->drain_node( )) && CORE->leave_node( ) == CoreStatus::BUSY,
        "viewer did not block worker departure");
    binding->close_session( );
    require(
        !CORE->read_subscriptions(TICKET) && !relay->read(RETRY_DELAY).chunk &&
            applied(CORE->leave_node( )),
        "closed connection retained subscriptions or blocked worker departure");
    const auto REMOVED = CORE->read_source(CAMERA);
    require(!REMOVED, "a departed worker retained access to the authority");
    std::cout << (mode == CoordinationMode::PEER ? "Peer" : "Coordinator")
              << " runtime passed placement, relay, worker recovery and voter "
                 "replacement\n";
}

bool finish_maintenance(ClusterCore& core, std::string_view local,
                        const PeerControlClient* failed_voter) {
    const auto SOURCE = core.read_source(CAMERA);
    if (!SOURCE || !SOURCE->removed) {
        return false;
    }
    if (core.read_source(MAINTENANCE_COMPLETE)) {
        return true;
    }
    if (failed_voter != nullptr && failed_voter->hello( )) {
        return false;
    }
    const NodeId          FAILED{.value = RESTART};
    const NodeId          REPLACEMENT{.value = STANDBY};
    const NodeId          REMOVED{.value = NAMES.front( )};
    constexpr std::size_t AUTHORITY_SHARD = 0;
    const auto RECOVERED = core.retire_failed_worker(FAILED, {.value = "first"},
                                                     "fixture process exited");
    if (!applied(RECOVERED) ||
        core.add_voter(AUTHORITY_SHARD, REPLACEMENT) != CoreStatus::UNCHANGED) {
        return false;
    }
    if (local != STANDBY) {
        static_cast<void>(
            core.transfer_leadership(AUTHORITY_SHARD, REPLACEMENT));
        return false;
    }
    if (core.remove_voter(AUTHORITY_SHARD, REMOVED) != CoreStatus::UNCHANGED) {
        return false;
    }
    const auto AUTHORITY = core.read_local_authority(AUTHORITY_SHARD);
    if (!AUTHORITY || AUTHORITY->configuration_index == 0 ||
        AUTHORITY->members.size( ) != VOTER_COUNT ||
        std::ranges::any_of(AUTHORITY->members, [&REMOVED](const auto& member) {
            return !member.voting || member.node == REMOVED;
        })) {
        return false;
    }
    return applied(core.register_source(MAINTENANCE_COMPLETE,
                                        "confirm-maintenance", "fixture")
                       .status);
}

std::jthread start_maintenance(
    ClusterCore& core, std::string_view local,
    std::unique_ptr<PeerControlClient> failed_voter = nullptr) {
    return std::jthread([&core, local, failed_voter = std::move(failed_voter)](
                            const std::stop_token& stop) {
        while (!stop.stop_requested( ) && !applied(core.join_node( ))) {
            std::this_thread::sleep_for(RETRY_DELAY);
        }
        while (!stop.stop_requested( ) &&
               !finish_maintenance(core, local, failed_voter.get( ))) {
            std::this_thread::sleep_for(RETRY_DELAY);
        }
    });
}

std::unique_ptr<PeerControlClient> watch_old_voter(
    std::string_view name, const PeerTlsMaterial& material) {
    constexpr auto DEADLINE = std::chrono::milliseconds(250);
    auto           local    = registration(name);
    local.cluster_id        = "public-peer";
    const NodeId OLD{.value = NAMES.front( )};
    return std::make_unique<PeerControlClient>(
        OLD.value + ":50103", local,
        PeerTrust{.cluster_id      = local.cluster_id,
                  .mode            = local.mode,
                  .node_id         = OLD,
                  .certificate_dns = OLD.value},
        material, DEADLINE);
}

void serve(std::string_view voter, const PeerTlsMaterial& material) {
    const auto NODE = voter == STANDBY ? nullptr : make_node(voter, material);
    auto       peer = make_cluster(voter, CoordinationMode::PEER, material);
    const auto COORDINATOR =
        make_cluster(voter, CoordinationMode::COORDINATOR, material);
    std::jthread peer_retirement;
    std::jthread coordinator_retirement;
    if (voter == NAMES.at(DESTINATION) && NODE) {
        publish_camera(*peer);
        publish_camera(*COORDINATOR);
        peer_retirement        = start_camera_retirement(*peer);
        coordinator_retirement = start_camera_retirement(*COORDINATOR);
        const auto                    ADMISSION = NODE->client_admission( );
        const SessionAdmissionRequest REQUEST{
            .request_id = "local-worker-booking",
            .connection = {.session_id = {.value = "bob"},
                           .generation = {.value = 0}},
            .eligible_nodes =
                std::vector<NodeId>{{.value = std::string(voter)}},
        };
        const auto TICKET  = reserve(*ADMISSION, REQUEST);
        auto       binding = ADMISSION->prepare_connection(REQUEST.connection);
        require(binding &&
                    binding->bind_session(TICKET) == SessionBindResult::BOUND,
                "host could not bind the durable local booking");
        binding->close_session( );
        require(std::holds_alternative<SessionAdmissionAlreadyBound>(
                    ADMISSION->reserve_session(REQUEST)),
                "a closed host slot lost its bound outcome");
        std::cout << "Peer destination bound the ticket through the host API"
                  << '\n'
                  << std::flush;
    }
    const auto COORDINATOR_MAINTENANCE = start_maintenance(*COORDINATOR, voter);
    require(COORDINATOR_MAINTENANCE.joinable( ),
            "coordinator maintenance did not start");
    std::jthread peer_maintenance;
    if (voter == NAMES.front( )) {
        join_cluster(*peer);
        wait_for(
            [&peer] {
                const auto SOURCE = peer->read_source(CAMERA);
                return SOURCE && SOURCE->removed;
            },
            "the old peer voter never reached its shutdown trigger");
        peer.reset( );
    } else {
        peer_maintenance =
            start_maintenance(*peer, voter, watch_old_voter(voter, material));
        require(peer_maintenance.joinable( ), "peer maintenance did not start");
    }
    for (;;) {
        std::this_thread::sleep_for(std::chrono::hours(1));
    }
}

std::optional<v1::BookingCommandResult> submit(
    const std::array<std::unique_ptr<PeerControlClient>, VOTER_COUNT>& voters,
    const v1::BookingCommand& command) {
    const auto DEADLINE = std::chrono::steady_clock::now( ) + WAIT_LIMIT;
    while (std::chrono::steady_clock::now( ) < DEADLINE) {
        for (const auto& voter : voters) {
            auto result = voter->submit({.value = "first"}, 0, command);
            if (result) {
                return result;
            }
        }
        std::this_thread::sleep_for(RETRY_DELAY);
    }
    return std::nullopt;
}

void run(const PeerTlsMaterial& material,
         const PeerTlsMaterial& restart_material) {
    const auto LOCAL = registration(NAMES.back( ));
    std::array<std::unique_ptr<PeerControlClient>, VOTER_COUNT> voters;
    for (std::size_t index = 0; index < voters.size( ); ++index) {
        const auto* name = NAMES.at(index);
        voters.at(index) = std::make_unique<PeerControlClient>(
            endpoint(name), LOCAL,
            PeerTrust{.cluster_id      = LOCAL.cluster_id,
                      .mode            = LOCAL.mode,
                      .node_id         = {.value = name},
                      .certificate_dns = name},
            material, TIMEOUT);
    }
    v1::BookingCommand command;
    *command.mutable_propose( )->mutable_key( ) =
        encode_reservation_key(BOOKING);
    const auto PROPOSED = submit(voters, command);
    if (!PROPOSED || !PROPOSED->has_record( ) ||
        decode_reservation_key(PROPOSED->record( ).key( )) != BOOKING) {
        throw std::runtime_error("voters did not commit the booking");
    }
    const auto PENDING = voters.at(DESTINATION)->reserve(BOOKING);
    if (!PENDING || PENDING->result != SessionBookingResult{
                                           SessionReservationState::PENDING}) {
        throw std::runtime_error("destination did not find the quorum booking");
    }
    auto* observation = command.mutable_observe( );
    observation->set_expected_revision(PROPOSED->record( ).revision( ));
    auto* reply                  = observation->mutable_reply( );
    *reply->mutable_key( )       = encode_reservation_key(PENDING->key);
    const auto DEST              = registration(NAMES.at(DESTINATION));
    *reply->mutable_responder( ) = encode_peer_identity(DEST);
    reply->set_outcome(v1::BOOKING_OUTCOME_PENDING);
    const auto RECORDED = submit(voters, command);
    require(RECORDED && RECORDED->has_record( ) &&
                RECORDED->record( ).outcome( ) == v1::BOOKING_OUTCOME_PENDING,
            "voters did not record the destination's acknowledgement");
    const auto CANCELLED = voters.at(DESTINATION)->cancel(BOOKING);
    require(CANCELLED.reply &&
                CANCELLED.reply->result ==
                    SessionBookingResult{SessionReservationState::CANCELLED},
            "destination could not cancel Alice's probe booking");

    const auto              INGRESS   = make_node(NAMES.back( ), material);
    const auto              ADMISSION = INGRESS->client_admission( );
    SessionAdmissionRequest request{
        .request_id     = "remote-worker-booking",
        .connection     = {.session_id = {.value = "carol"},
                           .generation = {.value = 0}},
        .eligible_nodes = std::vector<NodeId>{{.value = NAMES.at(DESTINATION)}},
    };
    const auto TICKET = reserve(*ADMISSION, request);
    require(
        reserve(*ADMISSION, request) == TICKET &&
            ADMISSION->cancel_session(TICKET) == SessionCancelResult::CANCELLED,
        "host could not replay and cancel the remote ticket");
    const auto  AFTER_CANCEL = ADMISSION->reserve_session(request);
    const auto* status = std::get_if<SessionReserveFailure>(&AFTER_CANCEL);
    require(status != nullptr && *status == SessionReserveFailure::NO_CAPACITY,
            "cancelled ticket unexpectedly became reusable");
    request.connection.session_id.value = "different-session";
    const auto CONFLICT                 = ADMISSION->reserve_session(request);
    status = std::get_if<SessionReserveFailure>(&CONFLICT);
    require(
        status != nullptr && *status == SessionReserveFailure::INVALID_REQUEST,
        "request id could be reused for a different session");
    std::cout
        << "Three peer voters committed the booking and destination result\n";
    check_public_cluster(material, restart_material, CoordinationMode::PEER);
    check_public_cluster(material, restart_material,
                         CoordinationMode::COORDINATOR);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        constexpr std::size_t ARG_COUNT = 4;
        const std::span       ARGS(argv, static_cast<std::size_t>(argc));
        require(ARGS.size( ) == ARG_COUNT,
                "usage: peer_raft_probe role roots identity");
        test::initialize_probe_tls( );
        const std::string_view ROLE(ARGS[1]);
        const auto MATERIAL = test::read_tls_material(ARGS[2], ARGS[3]);
        if (ROLE == NAMES.back( )) {
            const auto RESTART_TLS =
                test::read_tls_material(ARGS[2], "/credentials/raft-restart");
            run(MATERIAL, RESTART_TLS);
        } else if (ROLE == "worker-exit") {
            const auto PEER =
                make_cluster(RESTART, CoordinationMode::PEER, MATERIAL);
            const auto COORDINATOR =
                make_cluster(RESTART, CoordinationMode::COORDINATOR, MATERIAL);
            join_cluster(*PEER);
            join_cluster(*COORDINATOR);
            const auto PEER_BINDING =
                hold_recovery_session(*PEER, "before-worker-exit", 1);
            const auto COORDINATOR_BINDING =
                hold_recovery_session(*COORDINATOR, "before-worker-exit", 1);
            require(PEER_BINDING && COORDINATOR_BINDING,
                    "worker had no live sessions at exit");
            std::_Exit(EXIT_SUCCESS);
        } else if (ROLE == "enrolled-worker") {
            serve_enrolled_worker(MATERIAL);
        } else if (ROLE == "enrollment-driver") {
            run_enrollment(
                MATERIAL,
                test::read_tls_material(ARGS[2], "/credentials/raft-enrolled"));
        } else {
            serve(ROLE, MATERIAL);
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what( ) << '\n';
        return 1;
    }
}
