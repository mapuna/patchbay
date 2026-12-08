/*
 * open peer control connections with mutual tls. send discovery, booking,
 * and load calls with deadlines. verify each responder before accepting its
 * claims, including startup configuration from a pinned seed. reject a
 * booking reply for a different key or process and leave a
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

#include "peer_relay_wire.hpp"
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
    server->Shutdown(std::chrono::system_clock::now( ));
    server->Wait( );
}

PeerControlClient::PeerControlClient(
    const std::string& endpoint, const NodeRegistration& local,
    PeerTrust expected, const PeerTlsMaterial& tls,
    std::chrono::milliseconds             rpc_timeout,
    const std::optional<NodeIncarnation>& replica)
    : PeerControlClient(endpoint, local, std::move(expected),
                        make_peer_tls_credentials(tls).dialer, rpc_timeout,
                        replica) {}

PeerControlClient::PeerControlClient(
    const std::string& endpoint, const NodeRegistration& local,
    PeerTrust                                        expected,
    const std::shared_ptr<grpc::ChannelCredentials>& credentials,
    std::chrono::milliseconds                        rpc_timeout,
    const std::optional<NodeIncarnation>&            replica)
    : local_identity(encode_peer_identity(local)),
      authority_identity(encode_peer_identity(local, replica)),
      peer(std::move(expected)),
      timeout(rpc_timeout) {
    if (endpoint.empty( ) || !credentials ||
        timeout <= std::chrono::milliseconds::zero( ) ||
        peer.node_id.value.empty( ) || peer.certificate_dns.empty( ) ||
        peer.cluster_id != local.cluster_id || peer.mode != local.mode) {
        throw std::invalid_argument(
            "invalid peer control dialer configuration");
    }
    grpc::ChannelArguments arguments;
    arguments.SetSslTargetNameOverride(peer.certificate_dns);
    stub = v1::PeerControl::NewStub(
        grpc::CreateCustomChannel(endpoint, credentials, arguments));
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

std::optional<v1::ClusterBootstrapReply> PeerControlClient::bootstrap( ) const {
    grpc::ClientContext context;
    set_deadline(context);
    v1::HelloRequest request;
    *request.mutable_caller( ) = local_identity;
    request.set_expected_node_id(peer.node_id.value);
    v1::ClusterBootstrapReply response;
    if (!stub->Bootstrap(&context, request, &response).ok( )) {
        return std::nullopt;
    }
    const auto AUTH = context.auth_context( );
    if (!AUTH ||
        verify_hello_peer(*AUTH, response.responder( ), peer) !=
            PeerIdentityStatus::VERIFIED ||
        response.caller_endpoint( ).node_id( ) !=
            local_identity.process( ).node_id( )) {
        return std::nullopt;
    }
    return response;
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

SessionBookingInspection PeerControlClient::cancel(
    const SessionReservationKey& key) const {
    if (!key_targets_peer(key)) {
        return { };
    }
    grpc::ClientContext context;
    set_deadline(context);
    v1::CancelSessionRequest request;
    *request.mutable_caller( ) = local_identity;
    *request.mutable_key( )    = encode_reservation_key(key);
    v1::SessionBookingResponse response;
    if (!stub->CancelSession(&context, request, &response).ok( )) {
        return { };
    }
    return read_booking_reply(context, response, key, true);
}

std::optional<PeerSessionLoad> PeerControlClient::read_load(
    const NodeIncarnation& incarnation) const {
    if (incarnation.value.empty( )) {
        return std::nullopt;
    }
    grpc::ClientContext context;
    set_deadline(context);
    v1::ReadLoadRequest request;
    *request.mutable_caller( ) = local_identity;
    request.mutable_expected_destination( )->set_node_id(peer.node_id.value);
    request.mutable_expected_destination( )->set_incarnation(incarnation.value);
    v1::ReadLoadResponse response;
    if (!stub->ReadLoad(&context, request, &response).ok( )) {
        return std::nullopt;
    }
    const auto AUTH = context.auth_context( );
    if (!AUTH ||
        verify_current_peer(*AUTH, response.responder( ), peer, incarnation) !=
            PeerIdentityStatus::VERIFIED ||
        !std::in_range<std::size_t>(response.session_limit( )) ||
        response.active_sessions( ) > response.session_limit( ) ||
        response.pending_reservations( ) >
            response.session_limit( ) - response.active_sessions( )) {
        return std::nullopt;
    }
    return PeerSessionLoad{
        .limit = static_cast<std::size_t>(response.session_limit( )),
        .load  = {.active_sessions =
                      static_cast<std::size_t>(response.active_sessions( )),
                  .pending_reservations = static_cast<std::size_t>(
                     response.pending_reservations( ))},
    };
}

namespace {

PeerRelayResult receive_relay_frames(grpc::ClientReader<v1::RelayFrame>& reader,
                                     const PeerRelaySink&                sink,
                                     const std::stop_token&              stop) {
    v1::RelayFrame frame;
    while (reader.Read(&frame)) {
        if (!frame.has_chunk( ) ||
            frame.chunk( ).size( ) > MAX_RELAY_CHUNK_BYTES) {
            return PeerRelayResult::UNAVAILABLE;
        }
        if (stop.stop_requested( ) || !sink(frame.chunk( ))) {
            return PeerRelayResult::STOPPED;
        }
    }
    return PeerRelayResult::ENDED;
}

}  // namespace

PeerRelayResult PeerControlClient::relay(const PeerFeedKey&     key,
                                         const PeerRelaySink&   sink,
                                         const std::stop_token& stop) const {
    const auto& owner = key.stream.assignment;
    if (!sink || owner.owner_id != peer.node_id ||
        key.serving_node_id.value != local_identity.process( ).node_id( ) ||
        key.serving_incarnation.value !=
            local_identity.process( ).incarnation( )) {
        return PeerRelayResult::UNAVAILABLE;
    }
    grpc::ClientContext      context;
    const std::stop_callback CANCEL(stop, [&context] { context.TryCancel( ); });
    if (stop.stop_requested( )) {
        return PeerRelayResult::STOPPED;
    }
    v1::OpenRelayRequest request;
    *request.mutable_caller( ) = local_identity;
    *request.mutable_key( )    = encode_relay_key(key);
    auto reader                = stub->OpenRelay(&context, request);
    auto result                = PeerRelayResult::UNAVAILABLE;
    try {
        v1::RelayFrame frame;
        if (reader->Read(&frame) && frame.has_start( )) {
            const auto AUTH = context.auth_context( );
            if (AUTH &&
                verify_current_peer(*AUTH, frame.start( ).responder( ), peer,
                                    owner.owner_incarnation) ==
                    PeerIdentityStatus::VERIFIED &&
                decode_relay_key(frame.start( ).key( )) == key) {
                result = receive_relay_frames(*reader, sink, stop);
            }
        }
    } catch (...) {
        result = PeerRelayResult::UNAVAILABLE;
    }
    if (result != PeerRelayResult::ENDED) {
        context.TryCancel( );
    }
    const auto STATUS = reader->Finish( );
    if (stop.stop_requested( )) {
        return PeerRelayResult::STOPPED;
    }
    return result == PeerRelayResult::ENDED && !STATUS.ok( )
               ? PeerRelayResult::UNAVAILABLE
               : result;
}

std::optional<v1::RaftExchangeReply> PeerControlClient::exchange(
    const NodeIncarnation& incarnation, v1::RaftExchange request,
    std::chrono::milliseconds deadline) const {
    grpc::ClientContext context;
    context.set_deadline(
        gpr_time_add(gpr_now(GPR_CLOCK_MONOTONIC),
                     gpr_time_from_millis(deadline.count( ), GPR_TIMESPAN)));
    *request.mutable_caller( ) = authority_identity;
    request.mutable_destination( )->set_node_id(peer.node_id.value);
    request.mutable_destination( )->set_incarnation(incarnation.value);
    v1::RaftExchangeReply response;
    if (!stub->ExchangeRaft(&context, request, &response).ok( )) {
        return std::nullopt;
    }
    const auto AUTH = context.auth_context( );
    if (!AUTH ||
        verify_current_peer(*AUTH, response.responder( ), peer, incarnation) !=
            PeerIdentityStatus::VERIFIED) {
        return std::nullopt;
    }
    return response;
}

std::optional<v1::BookingCommandResult> PeerControlClient::submit(
    const NodeIncarnation& incarnation, std::uint64_t shard,
    const v1::BookingCommand& command) const {
    grpc::ClientContext context;
    set_deadline(context);
    v1::BookingSubmission request;
    *request.mutable_caller( ) = local_identity;
    request.mutable_destination( )->set_node_id(peer.node_id.value);
    request.mutable_destination( )->set_incarnation(incarnation.value);
    request.set_shard(shard);
    *request.mutable_command( ) = command;
    v1::BookingSubmissionReply response;
    if (!stub->SubmitBooking(&context, request, &response).ok( )) {
        return std::nullopt;
    }
    const auto AUTH = context.auth_context( );
    if (!AUTH || !response.has_result( ) ||
        verify_current_peer(*AUTH, response.responder( ), peer, incarnation) !=
            PeerIdentityStatus::VERIFIED) {
        return std::nullopt;
    }
    return std::move(*response.mutable_result( ));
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
