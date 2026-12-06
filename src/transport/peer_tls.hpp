/*
 * build listener and dialer credentials from the node's certificate chain,
 * private key, and trusted roots. require tls 1.3 or later and certificate
 * verification on both ends, and verify the server's address on the dialer.
 * reject missing material and malformed pem blocks before returning either
 * credential. tls checks trust and key possession during the handshake.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_TLS_HPP
#define PATCHBAY_TRANSPORT_PEER_TLS_HPP

#include <grpc/grpc_security_constants.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/security/tls_certificate_provider.h>
#include <grpcpp/security/tls_certificate_verifier.h>
#include <grpcpp/security/tls_credentials_options.h>

#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace patchbay::transport {

/* receive pem material from the application or deployment. */
struct PeerTlsMaterial {
    std::string trusted_roots;
    std::string private_key;
    std::string certificate_chain;
};

/* credentials for the two sides of a peer connection. */
struct PeerTlsCredentials {
    std::shared_ptr<grpc::ServerCredentials>  listener;
    std::shared_ptr<grpc::ChannelCredentials> dialer;
};

/*
 * use the same trust roots and local identity on both sides. the peer
 * control service checks cluster membership after tls authenticates a peer.
 */
[[nodiscard]] inline PeerTlsCredentials make_peer_tls_credentials(
    const PeerTlsMaterial& material) {
    if (material.trusted_roots.empty( ) || material.private_key.empty( ) ||
        material.certificate_chain.empty( )) {
        throw std::invalid_argument(
            "peer TLS requires trusted roots, a private key, and a certificate "
            "chain");
    }

    const auto PROVIDER =
        std::make_shared<grpc::experimental::InMemoryCertificateProvider>( );
    if (!PROVIDER->UpdateRoot(material.trusted_roots).ok( )) {
        throw std::invalid_argument("invalid peer TLS trust roots");
    }
    const auto IDENTITY = PROVIDER->UpdateIdentityKeyCertPair(
        std::vector<grpc::experimental::IdentityKeyOrSignerCertPair>{
            {.private_key       = material.private_key,
             .certificate_chain = material.certificate_chain}});
    if (!IDENTITY.ok( ) || !PROVIDER->ValidateCredentials( ).ok( )) {
        throw std::invalid_argument("invalid peer TLS certificate material");
    }

    auto server_options =
        grpc::experimental::TlsServerCredentialsOptions::Create(PROVIDER);
    if (!server_options.ok( )) {
        throw std::runtime_error("could not configure peer TLS listener");
    }
    server_options->set_root_certificate_provider(PROVIDER);
    server_options->set_cert_request_type(
        GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY);
    server_options->set_min_tls_version(TLS1_3);

    grpc::experimental::TlsChannelCredentialsOptions channel_options;
    channel_options.set_root_certificate_provider(PROVIDER);
    channel_options.set_identity_certificate_provider(PROVIDER);
    channel_options.set_verify_server_certs(true);
    channel_options.set_certificate_verifier(
        std::make_shared<grpc::experimental::HostNameCertificateVerifier>( ));
    channel_options.set_min_tls_version(TLS1_3);

    PeerTlsCredentials credentials{
        .listener = grpc::experimental::TlsServerCredentials(*server_options),
        .dialer   = grpc::experimental::TlsCredentials(channel_options)};
    if (!credentials.listener || !credentials.dialer) {
        throw std::runtime_error("could not create peer TLS credentials");
    }
    return credentials;
}

}  // namespace patchbay::transport

#endif
