/*
 * dispatch voter exchanges and booking submissions to the local shard.
 * reserve worker enrollment and failed-worker retirement for the local
 * authority host.
 * disclose startup configuration only to the authenticated worker named in
 * the request after the authority confirms its enrollment.
 * serve an existing representation to a current receiver by sending its
 * relay identity before any payload. pull one chunk at a time and stop
 * when the receiver cancels or the route ceases to be current.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include "peer_control_service.hpp"

#include <utility>

#include "peer_relay_wire.hpp"

namespace patchbay::transport {

grpc::Status PeerControlService::verify_process(
    const grpc::ServerContext& context, const v1::PeerIdentity& caller,
    const v1::NodeProcess& destination, IdentityUse use) const {
    auto status = verify_caller(context, caller, use);
    if (!status.ok( )) {
        return status;
    }
    const auto& expected =
        use == IdentityUse::WORKER || use == IdentityUse::DISCOVERY
            ? responder.process( )
            : authority_responder.process( );
    if (destination.node_id( ) != expected.node_id( ) ||
        destination.incarnation( ) != expected.incarnation( )) {
        return {grpc::StatusCode::FAILED_PRECONDITION,
                "unexpected destination process"};
    }
    return grpc::Status::OK;
}

grpc::Status PeerControlService::ExchangeRaft(grpc::ServerContext*    context,
                                              const v1::RaftExchange* request,
                                              v1::RaftExchangeReply* response) {
    try {
        auto status =
            verify_process(*context, request->caller( ),
                           request->destination( ), IdentityUse::VOTER);
        if (!status.ok( )) {
            return status;
        }
        auto result = access.authority.exchange
                          ? access.authority.exchange(*request)
                          : std::nullopt;
        if (!result) {
            return {grpc::StatusCode::UNAVAILABLE,
                    "shard exchange unavailable"};
        }
        *result->mutable_responder( ) = authority_responder;
        *response                     = std::move(*result);
        return grpc::Status::OK;
    } catch (...) {
        return {grpc::StatusCode::INTERNAL, "shard exchange failed"};
    }
}

grpc::Status PeerControlService::Bootstrap(
    grpc::ServerContext* context, const v1::HelloRequest* request,
    v1::ClusterBootstrapReply* response) {
    try {
        auto status =
            verify_caller(*context, request->caller( ), IdentityUse::DISCOVERY);
        if (!status.ok( )) {
            return status;
        }
        if (request->expected_node_id( ) != responder.process( ).node_id( )) {
            return {grpc::StatusCode::FAILED_PRECONDITION,
                    "unexpected seed node"};
        }
        const NodeId CALLER{.value = request->caller( ).process( ).node_id( )};
        auto         result = access.authority.bootstrap
                                  ? access.authority.bootstrap(CALLER)
                                  : std::nullopt;
        if (!result) {
            return {grpc::StatusCode::UNAVAILABLE,
                    "worker bootstrap unavailable"};
        }
        *result->mutable_responder( ) = responder;
        *response                     = std::move(*result);
        return grpc::Status::OK;
    } catch (...) {
        return {grpc::StatusCode::INTERNAL, "worker bootstrap failed"};
    }
}

grpc::Status PeerControlService::SubmitBooking(
    grpc::ServerContext* context, const v1::BookingSubmission* request,
    v1::BookingSubmissionReply* response) {
    try {
        const auto& worker = request->command( ).worker( );
        if (worker.has_enroll( )) {
            return {grpc::StatusCode::FAILED_PRECONDITION,
                    "worker enrollment requires a local authority host"};
        }
        if (worker.has_retire_failed_evidence( )) {
            return {grpc::StatusCode::FAILED_PRECONDITION,
                    "worker recovery requires a local authority host"};
        }
        const auto USE    = worker.has_join( ) || worker.has_read_after( )
                                ? IdentityUse::ENROLLMENT
                                : IdentityUse::SUBMISSION;
        auto       status = verify_process(*context, request->caller( ),
                                           request->destination( ), USE);
        if (!status.ok( )) {
            return status;
        }
        const auto& caller = request->caller( ).process( );
        if (request->command( ).has_worker( ) && !worker.has_read_after( ) &&
            (worker.process( ).node_id( ) != caller.node_id( ) ||
             worker.process( ).incarnation( ) != caller.incarnation( ))) {
            return {grpc::StatusCode::FAILED_PRECONDITION,
                    "worker process does not match caller"};
        }
        auto result = access.authority.submit
                          ? access.authority.submit(request->shard( ),
                                                    request->command( ))
                          : std::nullopt;
        if (!result) {
            return {grpc::StatusCode::UNAVAILABLE,
                    "shard submission unavailable"};
        }
        *response->mutable_responder( ) = authority_responder;
        *response->mutable_result( )    = std::move(*result);
        return grpc::Status::OK;
    } catch (...) {
        return {grpc::StatusCode::INTERNAL, "shard submission failed"};
    }
}

namespace {

grpc::Status write_relay_chunks(PeerRelayReader&                    reader,
                                grpc::ServerWriter<v1::RelayFrame>& writer,
                                const PeerRelayCancelled&           cancelled) {
    v1::RelayFrame frame;
    while (!cancelled( )) {
        auto chunk = reader.next(cancelled);
        if (cancelled( )) {
            break;
        }
        if (!chunk) {
            return grpc::Status::OK;
        }
        if (chunk->size( ) > MAX_RELAY_CHUNK_BYTES) {
            return {grpc::StatusCode::RESOURCE_EXHAUSTED,
                    "relay chunk exceeds maximum size"};
        }
        frame.set_chunk(std::move(*chunk));
        if (!writer.Write(frame)) {
            break;
        }
    }
    return {grpc::StatusCode::CANCELLED, "relay stopped"};
}

}  // namespace

grpc::Status PeerControlService::OpenRelay(
    grpc::ServerContext* context, const v1::OpenRelayRequest* request,
    grpc::ServerWriter<v1::RelayFrame>* writer) {
    try {
        auto status =
            verify_caller(*context, request->caller( ), IdentityUse::WORKER);
        if (!status.ok( )) {
            return status;
        }
        if (!access.relays.open) {
            return {grpc::StatusCode::UNIMPLEMENTED, "peer relay unavailable"};
        }
        const auto  KEY    = decode_relay_key(request->key( ));
        const auto& caller = request->caller( ).process( );
        if (!KEY || KEY->serving_node_id.value != caller.node_id( ) ||
            KEY->serving_incarnation.value != caller.incarnation( ) ||
            KEY->stream.assignment.owner_id.value !=
                responder.process( ).node_id( ) ||
            KEY->stream.assignment.owner_incarnation.value !=
                responder.process( ).incarnation( )) {
            return {grpc::StatusCode::FAILED_PRECONDITION,
                    "unexpected relay processes"};
        }
        const PeerRelayCancelled CANCELLED = [&] {
            if (context->IsCancelled( ) ||
                (access.local_is_current && !access.local_is_current( ))) {
                return true;
            }
            const auto MEMBER = access.find_member(KEY->serving_node_id);
            return !MEMBER ||
                   MEMBER->current_incarnation != KEY->serving_incarnation ||
                   !access.relays.allowed(*KEY);
        };
        if (CANCELLED( )) {
            return {grpc::StatusCode::FAILED_PRECONDITION,
                    "relay is no longer current"};
        }
        auto reader = access.relays.open(*KEY);
        if (!reader || CANCELLED( )) {
            return {grpc::StatusCode::UNAVAILABLE, "relay could not open"};
        }

        v1::RelayFrame frame;
        *frame.mutable_start( )->mutable_responder( ) = responder;
        *frame.mutable_start( )->mutable_key( )       = request->key( );
        if (!writer->Write(frame)) {
            return {grpc::StatusCode::CANCELLED, "relay stopped"};
        }
        return write_relay_chunks(*reader, *writer, CANCELLED);
    } catch (...) {
        return {grpc::StatusCode::INTERNAL, "relay failed"};
    }
}

}  // namespace patchbay::transport
