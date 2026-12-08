/*
 * expose the private peer listener and client used by the booking protocol.
 * a listener serves a registered service using the local tls identity. a
 * client verifies each response against the expected peer and checks that
 * booking replies name the exact reservation and destination process.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_CONTROL_TRANSPORT_HPP
#define PATCHBAY_TRANSPORT_PEER_CONTROL_TRANSPORT_HPP

#include <grpcpp/client_context.h>
#include <grpcpp/server.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>

#include "../session_booking_recovery.hpp"
#include "../session_load.hpp"
#include "peer_control.grpc.pb.h"
#include "peer_identity.hpp"
#include "peer_relay_io.hpp"
#include "peer_tls.hpp"

namespace patchbay::transport {

struct PeerSessionLoad {
    std::size_t limit = 0;
    SessionLoad load;
};

/* keep the registered service alive until the listener has shut down. */
class PeerControlListener {
public:
    PeerControlListener(const std::string& endpoint, grpc::Service& service,
                        const PeerTlsMaterial& tls);
    PeerControlListener(const PeerControlListener&)            = delete;
    PeerControlListener& operator=(const PeerControlListener&) = delete;
    PeerControlListener(PeerControlListener&&)                 = delete;
    PeerControlListener& operator=(PeerControlListener&&)      = delete;
    ~PeerControlListener( );

    [[nodiscard]] int port( ) const { return bound_port; }

private:
    int                           bound_port = 0;
    std::unique_ptr<grpc::Server> server;
};

/* a client targets one configured node. each booking names its incarnation. */
class PeerControlClient {
public:
    PeerControlClient(
        const std::string& endpoint, const NodeRegistration& local,
        PeerTrust expected, const PeerTlsMaterial& tls,
        std::chrono::milliseconds             rpc_timeout,
        const std::optional<NodeIncarnation>& replica = std::nullopt);
    PeerControlClient(
        const std::string& endpoint, const NodeRegistration& local,
        PeerTrust                                        expected,
        const std::shared_ptr<grpc::ChannelCredentials>& credentials,
        std::chrono::milliseconds                        rpc_timeout,
        const std::optional<NodeIncarnation>& replica = std::nullopt);

    /* report the verified peer's claim for the membership layer to consider. */
    [[nodiscard]] std::optional<NodeIncarnation>           hello( ) const;
    [[nodiscard]] std::optional<v1::ClusterBootstrapReply> bootstrap( ) const;

    /* report only a verified booking result. an empty result is unresolved. */
    [[nodiscard]] std::optional<SessionBookingReply> reserve(
        const SessionReservationKey& key) const;

    /* an authenticated no-record reply carries the verified peer but no result.
     */
    [[nodiscard]] SessionBookingInspection inspect(
        const SessionReservationKey& key) const;

    [[nodiscard]] SessionBookingInspection cancel(
        const SessionReservationKey& key) const;

    [[nodiscard]] std::optional<PeerSessionLoad> read_load(
        const NodeIncarnation& incarnation) const;

    [[nodiscard]] PeerRelayResult relay(const PeerFeedKey&     key,
                                        const PeerRelaySink&   sink,
                                        const std::stop_token& stop) const;

    [[nodiscard]] std::optional<v1::RaftExchangeReply> exchange(
        const NodeIncarnation& incarnation, v1::RaftExchange request,
        std::chrono::milliseconds deadline) const;

    [[nodiscard]] std::optional<v1::BookingCommandResult> submit(
        const NodeIncarnation& incarnation, std::uint64_t shard,
        const v1::BookingCommand& command) const;

private:
    void               set_deadline(grpc::ClientContext& context) const;
    [[nodiscard]] bool key_targets_peer(const SessionReservationKey& key) const;
    [[nodiscard]] SessionBookingInspection read_booking_reply(
        const grpc::ClientContext&        context,
        const v1::SessionBookingResponse& response,
        const SessionReservationKey& key, bool inspecting) const;

    v1::PeerIdentity                       local_identity;
    v1::PeerIdentity                       authority_identity;
    PeerTrust                              peer;
    std::chrono::milliseconds              timeout;
    std::unique_ptr<v1::PeerControl::Stub> stub;
};

}  // namespace patchbay::transport

#endif
