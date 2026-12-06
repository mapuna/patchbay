/*
 * open peer control connections with mutual tls. send hello, reserve, and
 * inspect calls with deadlines. verify each responder before accepting its
 * claims. reject a booking reply for a different key or process and leave a
 * failed or interrupted call unresolved for the authority to reconcile.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include "peer_control_transport.hpp"

#include <grpc/support/time.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/server_builder.h>

#include <stdexcept>
#include <utility>

#include "session_booking_wire.hpp"

namespace patchbay::transport {

PeerControlListener::PeerControlListener(const std::string&     endpoint,
                                         grpc::Service&         service,
                                         const PeerTlsMaterial& tls) {
    if (endpoint.empty( )) {
        throw std::invalid_argument("peer listener requires an endpoint");
    }
    grpc::ServerBuilder builder;
    builder.AddListeningPort(endpoint, make_peer_tls_credentials(tls).listener,
                             &bound_port);
    builder.RegisterService(&service);
    server = builder.BuildAndStart( );
    if (!server || bound_port == 0) {
        if (server) {
            server->Shutdown( );
        }
        throw std::runtime_error("could not listen for peer control calls");
    }
}

PeerControlListener::~PeerControlListener( ) {
    server->Shutdown( );
    server->Wait( );
}

PeerControlClient::PeerControlClient(const std::string&        endpoint,
                                     const NodeRegistration&   local,
                                     PeerTrust                 expected,
                                     const PeerTlsMaterial&    tls,
                                     std::chrono::milliseconds rpc_timeout)
    : local_identity(encode_peer_identity(local)),
      peer(std::move(expected)),
      timeout(rpc_timeout) {
    if (endpoint.empty( ) || timeout <= std::chrono::milliseconds::zero( ) ||
        peer.node_id.value.empty( ) || peer.certificate_dns.empty( ) ||
        peer.cluster_id != local.cluster_id || peer.mode != local.mode) {
        throw std::invalid_argument(
            "invalid peer control dialer configuration");
    }
    stub = v1::PeerControl::NewStub(
        grpc::CreateChannel(endpoint, make_peer_tls_credentials(tls).dialer));
}

void PeerControlClient::set_deadline(grpc::ClientContext& context) const {
    context.set_deadline(
        gpr_time_add(gpr_now(GPR_CLOCK_MONOTONIC),
                     gpr_time_from_millis(timeout.count( ), GPR_TIMESPAN)));
}

std::optional<NodeIncarnation> PeerControlClient::hello( ) const {
    grpc::ClientContext context;
    set_deadline(context);
    v1::HelloRequest request;
    *request.mutable_caller( ) = local_identity;
    request.set_expected_node_id(peer.node_id.value);
    v1::HelloResponse response;
    if (!stub->Hello(&context, request, &response).ok( )) {
        return std::nullopt;
    }
    const auto AUTH = context.auth_context( );
    if (!AUTH || verify_hello_peer(*AUTH, response.responder( ), peer) !=
                     PeerIdentityStatus::VERIFIED) {
        return std::nullopt;
    }
    return NodeIncarnation{.value =
                               response.responder( ).process( ).incarnation( )};
}

bool PeerControlClient::key_targets_peer(
    const SessionReservationKey& key) const {
    return key.serving_node_id == peer.node_id &&
           !key.serving_incarnation.value.empty( ) &&
           !key.session_id.value.empty( ) && !key.reservation_id.value.empty( );
}

std::optional<SessionBookingReply> PeerControlClient::reserve(
    const SessionReservationKey& key) const {
    if (!key_targets_peer(key)) {
        return std::nullopt;
    }
    grpc::ClientContext context;
    set_deadline(context);
    v1::ReserveSessionRequest request;
    *request.mutable_caller( ) = local_identity;
    *request.mutable_key( )    = encode_reservation_key(key);
    v1::SessionBookingResponse response;
    if (!stub->ReserveSession(&context, request, &response).ok( )) {
        return std::nullopt;
    }
    return read_booking_reply(context, response, key, false).reply;
}

SessionBookingInspection PeerControlClient::inspect(
    const SessionReservationKey& key) const {
    if (!key_targets_peer(key)) {
        return { };
    }
    grpc::ClientContext context;
    set_deadline(context);
    v1::InspectSessionRequest request;
    *request.mutable_caller( ) = local_identity;
    *request.mutable_key( )    = encode_reservation_key(key);
    v1::SessionBookingResponse response;
    if (!stub->InspectSession(&context, request, &response).ok( )) {
        return { };
    }
    return read_booking_reply(context, response, key, true);
}

SessionBookingInspection PeerControlClient::read_booking_reply(
    const grpc::ClientContext&        context,
    const v1::SessionBookingResponse& response,
    const SessionReservationKey& key, bool inspecting) const {
    const auto AUTH = context.auth_context( );
    if (!AUTH ||
        verify_current_peer(*AUTH, response.responder( ), peer,
                            key.serving_incarnation) !=
            PeerIdentityStatus::VERIFIED ||
        decode_reservation_key(response.key( )) != key) {
        return { };
    }
    const auto RESULT = decode_booking_outcome(response.outcome( ));
    if (!RESULT &&
        (!inspecting || response.outcome( ) != v1::BOOKING_OUTCOME_NO_RECORD)) {
        return { };
    }

    return {
        .authenticated_node_id     = peer.node_id,
        .authenticated_incarnation = key.serving_incarnation,
        .reply = RESULT ? std::optional{SessionBookingReply{key, *RESULT}}
                        : std::nullopt,
    };
}

}  // namespace patchbay::transport
