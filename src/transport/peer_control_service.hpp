/*
 * handle peer control rpcs at a destination process using its admission
 * table. identify a peer for hello and require its current incarnation for
 * booking calls. check the complete key and the caller's authority before
 * reserving or inspecting a slot. return the original key with the local
 * decision so a caller can recover after a lost response.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_CONTROL_SERVICE_HPP
#define PATCHBAY_TRANSPORT_PEER_CONTROL_SERVICE_HPP

#include <grpcpp/server_context.h>
#include <grpcpp/support/status.h>

#include <cstdint>
#include <functional>
#include <optional>
#include <patchbay/core.hpp>
#include <stdexcept>
#include <string>
#include <utility>

#include "../session_admission.hpp"
#include "peer_control.grpc.pb.h"
#include "peer_identity.hpp"
#include "session_booking_wire.hpp"

namespace patchbay::transport {

/* configured certificate identity and the incarnation accepted by membership.
 */
struct PeerControlMember {
    std::string                    certificate_dns;
    std::optional<NodeIncarnation> current_incarnation;
};

enum class PeerBookingOperation : std::uint8_t { RESERVE, INSPECT };

enum class PeerBookingAccess : std::uint8_t { ALLOWED, DENIED, UNAVAILABLE };

/*
 * look up a member in the local cluster. authorize the exact operation for
 * the verified caller and key. reserve requires a committed booking that
 * this caller may dispatch. both callbacks must support concurrent rpcs.
 */
struct PeerControlPolicy {
    std::function<std::optional<PeerControlMember>(const NodeId&)> find_member;
    std::function<PeerBookingAccess(PeerBookingOperation, const NodeId&,
                                    const NodeIncarnation&,
                                    const SessionReservationKey&)>
        authorize_booking;
};

/*
 * register on a listener that requires a verified client certificate and
 * tls 1.3 or later. keep the destination table alive for all service calls.
 */
class PeerControlService final : public v1::PeerControl::Service {
public:
    PeerControlService(const NodeRegistration& local,
                       SessionAdmission& destination, PeerControlPolicy policy)
        : admission(destination),
          access(std::move(policy)),
          responder(encode_peer_identity(local)),
          mode(local.mode) {
        if (!access.find_member || !access.authorize_booking) {
            throw std::invalid_argument(
                "peer control requires membership and authorization");
        }
    }

    /* report this process to a verified peer without changing membership. */
    grpc::Status Hello(grpc::ServerContext*    context,
                       const v1::HelloRequest* request,
                       v1::HelloResponse*      response) override {
        try {
            auto status = verify_caller(*context, request->caller( ), false);
            if (!status.ok( )) {
                return status;
            }
            if (request->expected_node_id( ) !=
                responder.process( ).node_id( )) {
                return {grpc::StatusCode::FAILED_PRECONDITION,
                        "unexpected destination node"};
            }
            *response->mutable_responder( ) = responder;
            return grpc::Status::OK;
        } catch (...) {
            return {grpc::StatusCode::INTERNAL, "peer hello failed"};
        }
    }

    /* reserve a slot for a committed booking at its named process. */
    grpc::Status ReserveSession(grpc::ServerContext*             context,
                                const v1::ReserveSessionRequest* request,
                                v1::SessionBookingResponse* response) override {
        return handle_booking(*context, request->caller( ), request->key( ),
                              PeerBookingOperation::RESERVE, *response);
    }

    /* inspect the original decision without creating a slot. */
    grpc::Status InspectSession(grpc::ServerContext*             context,
                                const v1::InspectSessionRequest* request,
                                v1::SessionBookingResponse* response) override {
        return handle_booking(*context, request->caller( ), request->key( ),
                              PeerBookingOperation::INSPECT, *response);
    }

private:
    [[nodiscard]] grpc::Status verify_caller(const grpc::ServerContext& context,
                                             const v1::PeerIdentity&    caller,
                                             bool require_current) const {
        const auto AUTH = context.auth_context( );
        if (!AUTH || !AUTH->IsPeerAuthenticated( )) {
            return {grpc::StatusCode::UNAUTHENTICATED,
                    "peer authentication required"};
        }
        const NodeId NODE{.value = caller.process( ).node_id( )};
        if (NODE.value.empty( )) {
            return {grpc::StatusCode::INVALID_ARGUMENT, "missing peer node"};
        }
        const auto MEMBER = access.find_member(NODE);
        if (!MEMBER) {
            return {grpc::StatusCode::UNAUTHENTICATED,
                    "peer identity rejected"};
        }
        const PeerTrust EXPECTED{
            .cluster_id      = responder.cluster_id( ),
            .mode            = mode,
            .node_id         = NODE,
            .certificate_dns = MEMBER->certificate_dns,
        };

        // an absent incarnation cannot match any valid current-peer claim.
        const auto RESULT =
            require_current
                ? verify_current_peer(
                      *AUTH, caller, EXPECTED,
                      MEMBER->current_incarnation.value_or(NodeIncarnation{ }))
                : verify_hello_peer(*AUTH, caller, EXPECTED);
        switch (RESULT) {
            case PeerIdentityStatus::VERIFIED:
                return grpc::Status::OK;
            case PeerIdentityStatus::UNAUTHENTICATED:
            case PeerIdentityStatus::WRONG_CERTIFICATE:
            case PeerIdentityStatus::WRONG_NODE:
                return {grpc::StatusCode::UNAUTHENTICATED,
                        "peer identity rejected"};
            case PeerIdentityStatus::INVALID_IDENTITY:
                return {grpc::StatusCode::INVALID_ARGUMENT,
                        "incomplete peer identity"};
            default:
                return {grpc::StatusCode::FAILED_PRECONDITION,
                        "peer configuration or incarnation mismatch"};
        }
    }

    [[nodiscard]] grpc::Status handle_booking(
        const grpc::ServerContext& context, const v1::PeerIdentity& caller,
        const v1::ReservationKey& wire_key, PeerBookingOperation operation,
        v1::SessionBookingResponse& response) const {
        try {
            auto status = verify_caller(context, caller, true);
            if (!status.ok( )) {
                return status;
            }
            const auto KEY = decode_reservation_key(wire_key);
            if (!KEY) {
                return {grpc::StatusCode::INVALID_ARGUMENT,
                        "incomplete reservation key"};
            }
            if (KEY->serving_node_id.value != responder.process( ).node_id( ) ||
                KEY->serving_incarnation.value !=
                    responder.process( ).incarnation( )) {
                return {grpc::StatusCode::FAILED_PRECONDITION,
                        "unexpected destination process"};
            }
            const auto ACCESS = access.authorize_booking(
                operation, NodeId{.value = caller.process( ).node_id( )},
                NodeIncarnation{.value = caller.process( ).incarnation( )},
                *KEY);
            if (ACCESS == PeerBookingAccess::UNAVAILABLE) {
                return {grpc::StatusCode::UNAVAILABLE,
                        "booking authority unavailable"};
            }
            if (ACCESS != PeerBookingAccess::ALLOWED) {
                return {grpc::StatusCode::PERMISSION_DENIED,
                        "booking operation denied"};
            }

            const auto DECISION =
                operation == PeerBookingOperation::RESERVE
                    ? std::optional<SessionBookingResult>{admission.get( )
                                                              .reserve(*KEY)}
                    : admission.get( ).inspect(*KEY);
            const auto OUTCOME =
                DECISION ? encode_booking_outcome(*DECISION)
                         : std::optional{v1::BOOKING_OUTCOME_NO_RECORD};
            if (!OUTCOME) {
                return {grpc::StatusCode::INTERNAL, "unknown booking outcome"};
            }
            *response.mutable_responder( ) = responder;
            *response.mutable_key( )       = encode_reservation_key(*KEY);
            response.set_outcome(*OUTCOME);
            return grpc::Status::OK;
        } catch (...) {
            return {grpc::StatusCode::INTERNAL, "booking operation failed"};
        }
    }

    std::reference_wrapper<SessionAdmission> admission;
    PeerControlPolicy                        access;
    v1::PeerIdentity                         responder;
    CoordinationMode                         mode;
};

}  // namespace patchbay::transport

#endif
