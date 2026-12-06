/*
 * check the identity claimed by a peer control message against the tls
 * connection and configured cluster membership. require the expected dns
 * identity, cluster, coordination mode, and protocol version before using
 * the claimed node. a hello can report a new process incarnation. booking
 * calls must also match the incarnation currently accepted for that node.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_IDENTITY_HPP
#define PATCHBAY_TRANSPORT_PEER_IDENTITY_HPP

#include <grpc/grpc_security_constants.h>
#include <grpcpp/security/auth_context.h>

#include <cstdint>
#include <patchbay/core.hpp>
#include <stdexcept>
#include <string>

#include "peer_control.pb.h"

namespace patchbay::transport {

inline constexpr std::uint32_t PEER_CONTROL_PROTOCOL_VERSION = 1;

/* encode the local process identity used in peer requests and replies. */
[[nodiscard]] inline v1::PeerIdentity encode_peer_identity(
    const NodeRegistration&               local,
    const std::optional<NodeIncarnation>& replica = std::nullopt) {
    const auto& incarnation = replica ? *replica : local.incarnation;
    if (local.cluster_id.empty( ) || local.node_id.value.empty( ) ||
        incarnation.value.empty( ) ||
        (local.mode != CoordinationMode::COORDINATOR &&
         local.mode != CoordinationMode::PEER)) {
        throw std::invalid_argument(
            "peer control requires a complete local identity");
    }
    v1::PeerIdentity identity;
    identity.set_cluster_id(local.cluster_id);
    identity.set_mode(local.mode == CoordinationMode::COORDINATOR
                          ? v1::COORDINATION_MODE_COORDINATOR
                          : v1::COORDINATION_MODE_PEER);
    identity.set_protocol_version(PEER_CONTROL_PROTOCOL_VERSION);
    identity.mutable_process( )->set_node_id(local.node_id.value);
    identity.mutable_process( )->set_incarnation(incarnation.value);
    return identity;
}

/* bind a certificate dns name unique to this node in the configured cluster. */
struct PeerTrust {
    std::string      cluster_id;
    CoordinationMode mode = CoordinationMode::COORDINATOR;
    NodeId           node_id;
    std::string      certificate_dns;
};

enum class PeerIdentityStatus : std::uint8_t {
    VERIFIED,
    UNAUTHENTICATED,
    WRONG_CERTIFICATE,
    INVALID_IDENTITY,
    WRONG_CLUSTER,
    WRONG_MODE,
    WRONG_VERSION,
    WRONG_NODE,
    WRONG_INCARNATION,
};

/*
 * check claims on a channel whose credentials require a verified peer
 * certificate. hello can report the incarnation before membership accepts it.
 */
[[nodiscard]] inline PeerIdentityStatus verify_hello_peer(
    const grpc::AuthContext& auth, const v1::PeerIdentity& claimed,
    const PeerTrust& expected) {
    const auto TRANSPORT =
        auth.FindPropertyValues(GRPC_TRANSPORT_SECURITY_TYPE_PROPERTY_NAME);
    if (!auth.IsPeerAuthenticated( ) || TRANSPORT.size( ) != 1 ||
        TRANSPORT.front( ) != GRPC_TLS_TRANSPORT_SECURITY_TYPE) {
        return PeerIdentityStatus::UNAUTHENTICATED;
    }

    const auto DNS_NAMES = auth.FindPropertyValues(GRPC_PEER_DNS_PROPERTY_NAME);
    if (expected.certificate_dns.empty( ) || DNS_NAMES.size( ) != 1 ||
        DNS_NAMES.front( ) != expected.certificate_dns) {
        return PeerIdentityStatus::WRONG_CERTIFICATE;
    }
    if (claimed.cluster_id( ).empty( ) || !claimed.has_process( ) ||
        claimed.process( ).node_id( ).empty( ) ||
        claimed.process( ).incarnation( ).empty( )) {
        return PeerIdentityStatus::INVALID_IDENTITY;
    }
    if (claimed.cluster_id( ) != expected.cluster_id) {
        return PeerIdentityStatus::WRONG_CLUSTER;
    }
    const bool MODE_MATCHES =
        (expected.mode == CoordinationMode::COORDINATOR &&
         claimed.mode( ) == v1::COORDINATION_MODE_COORDINATOR) ||
        (expected.mode == CoordinationMode::PEER &&
         claimed.mode( ) == v1::COORDINATION_MODE_PEER);
    if (!MODE_MATCHES) {
        return PeerIdentityStatus::WRONG_MODE;
    }
    if (claimed.protocol_version( ) != PEER_CONTROL_PROTOCOL_VERSION) {
        return PeerIdentityStatus::WRONG_VERSION;
    }
    if (claimed.process( ).node_id( ) != expected.node_id.value) {
        return PeerIdentityStatus::WRONG_NODE;
    }
    return PeerIdentityStatus::VERIFIED;
}

/* require the incarnation from membership for calls about an existing peer. */
[[nodiscard]] inline PeerIdentityStatus verify_current_peer(
    const grpc::AuthContext& auth, const v1::PeerIdentity& claimed,
    const PeerTrust& expected, const NodeIncarnation& current_incarnation) {
    const auto RESULT = verify_hello_peer(auth, claimed, expected);
    if (RESULT != PeerIdentityStatus::VERIFIED) {
        return RESULT;
    }
    if (claimed.process( ).incarnation( ) != current_incarnation.value) {
        return PeerIdentityStatus::WRONG_INCARNATION;
    }
    return PeerIdentityStatus::VERIFIED;
}

}  // namespace patchbay::transport

#endif
