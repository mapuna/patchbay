/*
 * run two configured workers in separate compose containers. check that
 * discovery does not admit a worker, exercise destination load, reserve and
 * cancel a booking, and read a real relay over the worker connection. apply
 * drain and replacement decisions to test process-specific routing.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

#include "peer_control_node.hpp"
#include "peer_relay_pool.hpp"
#include "test_tls_material.hpp"

namespace {

using namespace patchbay;
using namespace patchbay::transport;

constexpr auto         RPC_TIMEOUT  = std::chrono::seconds(3);
constexpr auto         SLOT_TIMEOUT = std::chrono::seconds(30);
const NodeRegistration ALPHA{
    .cluster_id  = "worker-test",
    .mode        = CoordinationMode::PEER,
    .node_id     = {.value = "alpha"},
    .incarnation = {.value = "a1"},
};
const NodeRegistration BETA{
    .cluster_id    = "worker-test",
    .mode          = CoordinationMode::PEER,
    .node_id       = {.value = "beta"},
    .incarnation   = {.value = "b1"},
    .session_limit = 1,
};
const std::array ENDPOINTS{
    PeerEndpoint{.node            = ALPHA.node_id,
                 .address         = "peer-alpha:50101",
                 .certificate_dns = "peer-alpha"},
    PeerEndpoint{.node            = BETA.node_id,
                 .address         = "peer-beta:50101",
                 .certificate_dns = "peer-beta"},
};
const SessionReservationKey BOOKING{
    .session_id          = {.value = "alice"},
    .session_generation  = {.value = 0},
    .serving_node_id     = BETA.node_id,
    .serving_incarnation = BETA.incarnation,
    .reservation_id      = {.value = "alice-1"},
};
const PeerFeedKey RELAY{
    .stream =
        {
            .assignment =
                {
                    .source_id         = {.value = "camera-7"},
                    .owner_id          = BETA.node_id,
                    .owner_incarnation = BETA.incarnation,
                    .generation        = {.value = 1},
                },
            .stream_instance_id = {.value = "stream-12"},
        },
    .representation_key  = {.value = "preview"},
    .serving_node_id     = ALPHA.node_id,
    .serving_incarnation = ALPHA.incarnation,
};
constexpr auto LISTEN = "0.0.0.0:50101";

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

PeerBookingAccess authorize(PeerBookingOperation, const NodeId& node,
                            const NodeIncarnation&       incarnation,
                            const SessionReservationKey& booking) {
    return node == ALPHA.node_id && incarnation == ALPHA.incarnation &&
                   booking == BOOKING
               ? PeerBookingAccess::ALLOWED
               : PeerBookingAccess::DENIED;
}

/* expose two opaque host chunks from the same stream instance. */
class CameraReader final : public PeerRelayReader {
public:
    [[nodiscard]] std::optional<std::string> next(
        const PeerRelayCancelled& cancelled) override {
        constexpr std::array<std::string_view, 2> CHUNKS{"camera-", "frame"};
        if (cancelled( ) || offset == CHUNKS.size( )) {
            return std::nullopt;
        }
        return std::string(CHUNKS.at(offset++));
    }

private:
    std::size_t offset = 0;
};

void apply_active(PeerControlNode& node, const NodeRegistration& registration) {
    require(node.apply_worker(registration.node_id,
                              {.incarnation = registration.incarnation,
                               .revision    = 1}) == CoreStatus::APPLIED,
            "initial activation failed");
}

PeerControlOptions options(const NodeRegistration& node) {
    return {.node                 = node,
            .listener             = LISTEN,
            .endpoints            = ENDPOINTS,
            .reservation_lifetime = SLOT_TIMEOUT,
            .rpc_timeout          = RPC_TIMEOUT};
}

void serve(const PeerTlsMaterial& material) {
    PeerControlNode node(
        options(BETA), material, authorize,
        {.allowed = [](const PeerFeedKey& key) { return key == RELAY; },
         .open =
             [](const PeerFeedKey&) {
                 return std::make_unique<CameraReader>( );
             }});
    apply_active(node, ALPHA);
    apply_active(node, BETA);
    for (;;) {
        std::this_thread::sleep_for(std::chrono::hours(1));
    }
}

void check_ready(const PeerTlsMaterial& material) {
    const PeerControlClient CLIENT("peer-beta:50101", ALPHA,
                                   {.cluster_id      = ALPHA.cluster_id,
                                    .mode            = ALPHA.mode,
                                    .node_id         = BETA.node_id,
                                    .certificate_dns = "peer-beta"},
                                   material, RPC_TIMEOUT);
    require(CLIENT.read_load(BETA.incarnation).has_value( ),
            "worker is not ready");
}

void check_booking(PeerControlNode& node) {
    const auto BEFORE = node.session_candidates( );
    require(BEFORE.size( ) == 2 &&
                std::ranges::any_of(
                    BEFORE,
                    [](const SessionBookingCandidate& candidate) {
                        return candidate.placement.node_id == BETA.node_id &&
                               candidate.placement.load.has_room(
                                   candidate.placement.session_limit);
                    }),
            "beta had no available slot for alice");
    const auto ENDPOINT = node.booking_endpoint(BOOKING);
    if (!ENDPOINT) {
        throw std::runtime_error("no destination for the committed booking");
    }
    const auto PENDING = ENDPOINT->reserve(BOOKING);
    require(
        PENDING && PENDING->result ==
                       SessionBookingResult{SessionReservationState::PENDING},
        "remote reserve failed");
    const auto AFTER = node.session_candidates( );
    require(std::ranges::any_of(
                AFTER,
                [](const SessionBookingCandidate& candidate) {
                    return candidate.placement.node_id == BETA.node_id &&
                           candidate.placement.load.pending_reservations == 1;
                }),
            "remote load did not count the pending slot");
    const auto CANCELLED = node.cancel(BOOKING);
    if (!CANCELLED.reply ||
        CANCELLED.reply->result !=
            SessionBookingResult{SessionReservationState::CANCELLED}) {
        throw std::runtime_error("remote cancellation failed");
    }
    const auto REPLAY = ENDPOINT->reserve(BOOKING);
    require(REPLAY && REPLAY->result == CANCELLED.reply->result,
            "remote reserve replay changed the cancelled outcome");
}

void check_relay(PeerControlNode& node) {
    std::string delivered;
    const auto  RESULT = node.relay(RELAY,
                                    [&](std::string_view chunk) {
                                       delivered.append(chunk);
                                       return true;
                                   },
                                    { });
    require(RESULT == PeerRelayResult::ENDED && delivered == "camera-frame",
            "relay did not deliver the source bytes");
    require(node.relay(RELAY, [](std::string_view) { return false; }, { }) ==
                PeerRelayResult::STOPPED,
            "the receiving sink could not stop the relay");
}

void check_shared_relay(PeerControlNode& node) {
    std::atomic<bool>         ready = false;
    std::atomic<unsigned int> opens = 0;
    PeerRelayPool             pool(
        [&](const PeerFeedKey& key, const PeerRelaySink& sink,
            const std::stop_token& stop) {
            while (!ready && !stop.stop_requested( )) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            ++opens;
            return node.relay(key, sink, stop);
        },
        4);
    auto alice        = pool.subscribe(RELAY);
    auto bob          = pool.subscribe(RELAY);
    ready             = true;
    const auto FIRST  = alice->read(RPC_TIMEOUT);
    const auto SHARED = bob->read(RPC_TIMEOUT);
    require(FIRST.chunk && FIRST.chunk == SHARED.chunk &&
                *FIRST.chunk == "camera-" && opens == 1,
            "matching subscribers used separate relays or chunks");
    alice->close( );
    const auto SECOND = bob->read(RPC_TIMEOUT);
    require(SECOND.chunk && *SECOND.chunk == "frame",
            "closing one subscriber interrupted the other");
}

void check_slow_subscriber(PeerControlNode& node) {
    std::atomic<bool> attached      = false;
    std::atomic<bool> fast_consumed = false;
    PeerRelayPool     pool(
        [&](const PeerFeedKey& key, const PeerRelaySink& sink,
            const std::stop_token& stop) {
            constexpr auto POLL = std::chrono::milliseconds(1);
            while (!attached && !stop.stop_requested( )) {
                std::this_thread::sleep_for(POLL);
            }
            return node.relay(
                key,
                [&](std::string_view chunk) {
                    const bool RECEIVING = sink(chunk);
                    while (RECEIVING && !fast_consumed &&
                           !stop.stop_requested( )) {
                        std::this_thread::sleep_for(POLL);
                    }
                    return RECEIVING;
                },
                stop);
        },
        1);
    auto fast          = pool.subscribe(RELAY);
    auto slow          = pool.subscribe(RELAY);
    attached           = true;
    const auto FIRST   = fast->read(RPC_TIMEOUT);
    fast_consumed      = true;
    const auto SECOND  = fast->read(RPC_TIMEOUT);
    const auto OVERRUN = slow->read(RPC_TIMEOUT);
    require(FIRST.chunk && SECOND.chunk && *SECOND.chunk == "frame" &&
                OVERRUN.state == PeerRelaySubscriptionState::OVERRUN &&
                !OVERRUN.chunk,
            "a stalled subscriber interrupted the fast subscriber");
}

void check_drain(PeerControlNode& node) {
    const PeerWorker DRAIN{.incarnation = BETA.incarnation,
                           .revision    = 2,
                           .state       = PeerWorkerState::DRAINING};
    require(node.apply_worker(BETA.node_id, DRAIN) == CoreStatus::APPLIED &&
                node.apply_worker(BETA.node_id, DRAIN) == CoreStatus::UNCHANGED,
            "drain decision failed");
    require(
        node.session_candidates( ).size( ) == 1 && node.inspect(BOOKING).reply,
        "drain must withdraw beta from placement and keep its bookings");
    auto left  = DRAIN;
    left.state = PeerWorkerState::LEFT;
    ++left.revision;
    require(node.apply_worker(BETA.node_id, left) == CoreStatus::APPLIED &&
                !node.booking_endpoint(BOOKING),
            "retired process remained eligible for booking delivery");
    require(
        node.apply_worker(BETA.node_id, DRAIN) == CoreStatus::STALE_REVISION &&
            node.apply_worker(BETA.node_id, {.incarnation = {.value = "b2"},
                                             .revision    = 4}) ==
                CoreStatus::APPLIED &&
            node.session_candidates( ).size( ) == 1,
        "the dialer accepted the old process's load for the new process");
}

void run(const PeerTlsMaterial& material) {
    PeerControlNode node(options(ALPHA), material, authorize);
    apply_active(node, ALPHA);
    require(node.discover(BETA.node_id) == BETA.incarnation &&
                node.session_candidates( ).size( ) == 1,
            "discovery activated a worker");
    apply_active(node, BETA);
    check_booking(node);
    check_relay(node);
    check_shared_relay(node);
    check_slow_subscriber(node);
    check_drain(node);
    std::cout << "Peer workers passed discovery, booking, relay and drain\n";
}

}  // namespace

int main(int argc, char** argv) {
    try {
        constexpr std::size_t ARG_COUNT = 4;
        const std::span       ARGS(argv, static_cast<std::size_t>(argc));
        require(ARGS.size( ) == ARG_COUNT,
                "usage: peer_node_probe serve|ready|run roots identity");
        test::initialize_probe_tls( );
        const auto MATERIAL = test::read_tls_material(ARGS[2], ARGS[3]);
        const std::string_view COMMAND(ARGS[1]);
        if (COMMAND == "serve") {
            serve(MATERIAL);
        } else if (COMMAND == "ready") {
            check_ready(MATERIAL);
        } else {
            require(COMMAND == "run", "unknown peer probe command");
            run(MATERIAL);
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what( ) << '\n';
        return 1;
    }
}
