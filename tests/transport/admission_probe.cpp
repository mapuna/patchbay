/*
 * exercise the private peer control transport between compose containers.
 * seed committed bookings in the fixture, delay one reserve reply after the
 * destination reserves the slot, and recover and bind that exact booking.
 * observe destination capacity and reject stale and unauthorized requests.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <variant>

#include "peer_control_service.hpp"
#include "peer_control_transport.hpp"
#include "session_booking_authority.hpp"
#include "session_ingress_receiver.hpp"
#include "test_tls_material.hpp"

namespace {

using namespace patchbay;
using namespace patchbay::transport;

constexpr auto         RPC_TIMEOUT           = std::chrono::seconds(3);
constexpr auto         FIRST_RESERVE_TIMEOUT = std::chrono::milliseconds(400);
constexpr auto         DELAYED_REPLY_TIME    = std::chrono::seconds(1);
constexpr auto         RESERVATION_LIFETIME  = std::chrono::seconds(30);
constexpr std::size_t  COMMAND_ARG_COUNT     = 5;
constexpr std::size_t  ROOTS_ARG             = 3;
constexpr auto         CLUSTER               = "admission-test";
const NodeRegistration SERVER{
    .cluster_id    = CLUSTER,
    .node_id       = {.value = "node-b"},
    .incarnation   = {.value = "b1"},
    .session_limit = 1,
};
const NodeRegistration CLIENT{
    .cluster_id  = CLUSTER,
    .node_id     = {.value = "node-a"},
    .incarnation = {.value = "a1"},
};

const SessionReservationKey ALICE{
    .session_id          = {.value = "alice"},
    .session_generation  = {.value = 0},
    .serving_node_id     = SERVER.node_id,
    .serving_incarnation = SERVER.incarnation,
    .reservation_id      = {.value = "booking-1"},
};
const SessionReservationKey BOB{
    .session_id          = {.value = "bob"},
    .session_generation  = {.value = 0},
    .serving_node_id     = SERVER.node_id,
    .serving_incarnation = SERVER.incarnation,
    .reservation_id      = {.value = "booking-2"},
};

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

void seed(LocalSessionBookingAuthority& authority) {
    for (const auto& key : {ALICE, BOB}) {
        require(authority.commit_booking(key, std::nullopt) ==
                    SessionBookingCommit::COMMITTED,
                "could not commit fixture booking");
    }
}

/* delay the first reply and let the fixture host bind after inspection. */
class AdmissionFixture final : public v1::PeerControl::Service {
public:
    AdmissionFixture( ) { seed(authority); }

    grpc::Status Hello(grpc::ServerContext*    context,
                       const v1::HelloRequest* request,
                       v1::HelloResponse*      response) override {
        return service.Hello(context, request, response);
    }

    grpc::Status ReserveSession(grpc::ServerContext*             context,
                                const v1::ReserveSessionRequest* request,
                                v1::SessionBookingResponse* response) override {
        auto status = service.ReserveSession(context, request, response);
        if (status.ok( ) &&
            request->key( ).reservation_id( ) == ALICE.reservation_id.value &&
            response->outcome( ) == v1::BOOKING_OUTCOME_PENDING &&
            delay_reply.exchange(false)) {
            std::this_thread::sleep_for(DELAYED_REPLY_TIME);
        }
        return status;
    }

    grpc::Status InspectSession(grpc::ServerContext*             context,
                                const v1::InspectSessionRequest* request,
                                v1::SessionBookingResponse* response) override {
        auto status = service.InspectSession(context, request, response);
        if (status.ok( ) &&
            request->key( ).reservation_id( ) == BOB.reservation_id.value) {
            /* simulate an authenticated reply with a different booking key. */
            response->mutable_key( )->set_reservation_id(
                ALICE.reservation_id.value);
            response->set_outcome(v1::BOOKING_OUTCOME_PENDING);
        }
        if (status.ok( ) &&
            request->key( ).reservation_id( ) == ALICE.reservation_id.value &&
            response->outcome( ) == v1::BOOKING_OUTCOME_PENDING &&
            bind_session.exchange(false)) {
            const auto BOUND = receiver.try_bind(ALICE, ALICE);
            const auto LOAD  = admission.load( );
            if (BOUND != ALICE || LOAD.active_sessions != 1 ||
                LOAD.pending_reservations != 0) {
                return {grpc::StatusCode::INTERNAL,
                        "unexpected destination slot state"};
            }
        }
        return status;
    }

private:
    SessionAdmission             admission{SERVER.node_id, SERVER.incarnation,
                               SERVER.session_limit, RESERVATION_LIFETIME};
    SessionIngressReceiver       receiver{admission, ALICE.session_id,
                                    ALICE.session_generation};
    LocalSessionBookingAuthority authority;
    PeerControlService           service{
        SERVER,
        admission,
                  {.find_member =
                       [](const NodeId& node) -> std::optional<PeerControlMember> {
             if (node != CLIENT.node_id) {
                 return std::nullopt;
             }
             return PeerControlMember{
                           .certificate_dns     = "node-a.patchbay.test",
                           .current_incarnation = CLIENT.incarnation};
         },
                   .authorize_booking =
                       [this](PeerBookingOperation, const NodeId& node,
                    const NodeIncarnation&       incarnation,
                    const SessionReservationKey& key) {
                 const auto RECORD = authority.read_current(
                     key.session_id, key.session_generation);
                 return node == CLIENT.node_id &&
                                incarnation == CLIENT.incarnation &&
                                RECORD.has_value( ) && RECORD->key == key
                                      ? PeerBookingAccess::ALLOWED
                                      : PeerBookingAccess::DENIED;
             }},
    };
    std::atomic<bool> delay_reply{true};
    std::atomic<bool> bind_session{true};
};

/* keep the fixture and listener alive while compose runs the client. */
void serve(const std::string& endpoint, const PeerTlsMaterial& tls) {
    AdmissionFixture          fixture;
    const PeerControlListener LISTENER(endpoint, fixture, tls);
    std::cout << "admission listener " << LISTENER.port( ) << '\n'
              << std::flush;
    for (;;) {
        std::this_thread::sleep_for(std::chrono::hours(1));
    }
}

PeerTrust server_trust(const NodeRegistration& local) {
    return {.cluster_id      = local.cluster_id,
            .mode            = local.mode,
            .node_id         = SERVER.node_id,
            .certificate_dns = "probe-server"};
}

void require_outcome(const SessionBookingRecoveryResult& result,
                     const SessionReservationKey&        key,
                     SessionBookingResult                expected) {
    const auto* const RECORD = std::get_if<SessionBookingRecord>(&result);
    require(
        RECORD != nullptr && RECORD->key == key && RECORD->result == expected,
        "authority did not record the expected outcome for the original key");
}

/* drive the same dispatch and recovery callbacks used by the booking protocol.
 */
void recover_lost_reply(const std::string& endpoint, const PeerTlsMaterial& tls,
                        const PeerControlClient& client) {
    const PeerControlClient SHORT_CLIENT(endpoint, CLIENT, server_trust(CLIENT),
                                         tls, FIRST_RESERVE_TIMEOUT);
    const auto INCARNATION = SHORT_CLIENT.hello( ).value_or(NodeIncarnation{ });
    require(INCARNATION == SERVER.incarnation,
            "could not verify the destination");

    LocalSessionBookingAuthority authority;
    seed(authority);
    const SessionBookingRecoveryOperations OPERATIONS{
        .read_current =
            [&authority](const SessionId&  session,
                         SessionGeneration generation) {
                return authority.read_current(session, generation);
            },
        .inspect_destination =
            [&client](const SessionReservationKey& key) {
                return client.inspect(key);
            },
        .submit_reply =
            [&authority](const SessionReservationKey&    key,
                         std::uint64_t                   revision,
                         const SessionBookingInspection& inspection) {
                return authority.submit_reply(key, revision, inspection);
            },
    };

    const auto LOST = dispatch_session_booking(
        ALICE, OPERATIONS.read_current, OPERATIONS.submit_reply,
        {.node_id     = SERVER.node_id,
         .incarnation = INCARNATION,
         .reserve     = [&SHORT_CLIENT](const SessionReservationKey& key) {
             return SHORT_CLIENT.reserve(key);
         }});
    require(std::get_if<SessionBookingRecoveryStatus>(&LOST) != nullptr &&
                std::get<SessionBookingRecoveryStatus>(LOST) ==
                    SessionBookingRecoveryStatus::DELIVERY_UNKNOWN,
            "the first reserve reply should miss its deadline");
    require_outcome(recover_session_booking(ALICE, OPERATIONS), ALICE,
                    SessionReservationState::PENDING);
    require_outcome(recover_session_booking(ALICE, OPERATIONS), ALICE,
                    SessionReservationState::BOUND);
    const auto REPLAY = client.reserve(ALICE);
    require(REPLAY && REPLAY->key == ALICE &&
                REPLAY->result ==
                    SessionBookingResult{SessionReservationState::BOUND},
            "replay should report the earlier bind");
    require_outcome(dispatch_session_booking(
                        BOB, OPERATIONS.read_current, OPERATIONS.submit_reply,
                        {.node_id     = SERVER.node_id,
                         .incarnation = INCARNATION,
                         .reserve =
                             [&client](const SessionReservationKey& key) {
                                 return client.reserve(key);
                             }}),
                    BOB, SessionReservationRefusal::FULL);
}

/* verify the cluster and incarnation boundaries before exercising admission. */
void run(const std::string& endpoint, const PeerTlsMaterial& tls,
         const PeerControlClient& client) {
    const auto MISSING = client.inspect(ALICE);
    require(MISSING.authenticated_node_id == SERVER.node_id &&
                MISSING.authenticated_incarnation == SERVER.incarnation &&
                !MISSING.reply,
            "expected a verified no-record response");
    const auto MISMATCH = client.inspect(BOB);
    require(MISMATCH.authenticated_node_id.value.empty( ) && !MISMATCH.reply,
            "accepted a reply for a different booking key");
    auto wrong_destination                      = ALICE;
    wrong_destination.serving_incarnation.value = "old-b";
    require(!client.reserve(wrong_destination),
            "a stale destination accepted a booking");
    auto uncommitted                 = ALICE;
    uncommitted.reservation_id.value = "uncommitted";
    require(!client.reserve(uncommitted),
            "an uncommitted reservation consumed a slot");

    auto stale              = CLIENT;
    stale.incarnation.value = "old-a";
    const PeerControlClient STALE_CLIENT(endpoint, stale, server_trust(stale),
                                         tls, RPC_TIMEOUT);
    require(STALE_CLIENT.hello( ) == SERVER.incarnation &&
                !STALE_CLIENT.reserve(ALICE),
            "a stale caller could not be fenced");
    auto other_cluster       = CLIENT;
    other_cluster.cluster_id = "other-cluster";
    const PeerControlClient OTHER_CLIENT(
        endpoint, other_cluster, server_trust(other_cluster), tls, RPC_TIMEOUT);
    require(!OTHER_CLIENT.hello( ), "a peer from another cluster passed hello");
    auto other_mode = CLIENT;
    other_mode.mode = CoordinationMode::PEER;
    const PeerControlClient OTHER_MODE_CLIENT(
        endpoint, other_mode, server_trust(other_mode), tls, RPC_TIMEOUT);
    require(!OTHER_MODE_CLIENT.hello( ), "a peer in another mode passed hello");

    recover_lost_reply(endpoint, tls, client);
    std::cout
        << "Peer control recovered the exact booking after a lost reply\n";
}

}  // namespace

int main(int argc, char* argv[]) {
    try {
        const std::span ARGS(argv, static_cast<std::size_t>(argc));
        require(ARGS.size( ) == COMMAND_ARG_COUNT,
                "usage: admission_probe serve|check|run|reject endpoint "
                "roots.pem identity");
        test::initialize_probe_tls( );
        const std::string_view COMMAND(ARGS[1]);
        const auto MATERIAL = test::read_tls_material(ARGS[ROOTS_ARG], ARGS[4]);
        if (COMMAND == "serve") {
            serve(ARGS[2], MATERIAL);
            return 0;
        }
        const PeerControlClient DIALER(ARGS[2], CLIENT, server_trust(CLIENT),
                                       MATERIAL, RPC_TIMEOUT);
        if (COMMAND == "reject") {
            require(!DIALER.hello( ), "unexpected peer established hello");
        } else if (COMMAND == "check") {
            require(DIALER.hello( ) == SERVER.incarnation,
                    "destination hello failed");
        } else {
            require(COMMAND == "run", "unknown admission probe command");
            run(ARGS[2], MATERIAL, DIALER);
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what( ) << '\n';
        return 1;
    }
}
