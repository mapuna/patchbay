/*
 * exercise mutual tls and certificate identity checks through a generated
 * grpc service between two test processes. the server listens at the supplied
 * endpoint, and its rpc authorizes the dns name from the client certificate.
 * use production credentials for tls 1.3. the tls 1.2 and plaintext
 * clients serve as controls for the production tls floor.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <grpc/grpc_security_constants.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/security/tls_certificate_provider.h>
#include <grpcpp/security/tls_certificate_verifier.h>
#include <grpcpp/security/tls_credentials_options.h>

#include <chrono>
#include <filesystem>
#include <iostream>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "probe.grpc.pb.h"
#include "test_tls_material.hpp"

namespace {

constexpr std::string_view EXPECTED_DNS = "node-a.patchbay.test";
constexpr auto             RPC_TIMEOUT  = std::chrono::seconds(3);
constexpr std::size_t      ARG_COUNT    = 6;
constexpr std::size_t      ROOT_ARG     = 3;
constexpr std::size_t      PROTOCOL_ARG = 5;

/* authorize the test client's dns identity from the grpc auth context. */
class ProbeService final : public qualification::PeerProbe::Service {
    grpc::Status Check(grpc::ServerContext *context,
                       const qualification::CheckRequest *,
                       qualification::CheckReply *reply) override {
        const auto AUTH = context->auth_context( );
        if (!AUTH || !AUTH->IsPeerAuthenticated( )) {
            return {grpc::StatusCode::UNAUTHENTICATED,
                    "client certificate required"};
        }
        const auto NAMES =
            AUTH->FindPropertyValues(GRPC_PEER_DNS_PROPERTY_NAME);
        if (NAMES.size( ) != 1 ||
            std::string_view(NAMES.front( ).data( ), NAMES.front( ).size( )) !=
                EXPECTED_DNS) {
            return {grpc::StatusCode::PERMISSION_DENIED,
                    "unexpected peer dns identity"};
        }

        reply->set_peer_dns(EXPECTED_DNS);
        return grpc::Status::OK;
    }
};

using patchbay::transport::test::read_pem;
using patchbay::transport::test::read_tls_material;

/* load the test ca and, when supplied, the local certificate and key. */
std::shared_ptr<grpc::experimental::InMemoryCertificateProvider> load_provider(
    const std::filesystem::path &root, const std::filesystem::path &identity) {
    auto provider =
        std::make_shared<grpc::experimental::InMemoryCertificateProvider>( );
    const auto ROOTS = provider->UpdateRoot(read_pem(root));
    if (!ROOTS.ok( )) {
        throw std::runtime_error(ROOTS.ToString( ));
    }

    if (identity != "-") {
        auto       key         = identity;
        auto       certificate = identity;
        const auto LOADED      = provider->UpdateIdentityKeyCertPair(
            std::vector<grpc::experimental::IdentityKeyOrSignerCertPair>{
                {.private_key = read_pem(key.replace_extension(".key")),
                      .certificate_chain =
                          read_pem(certificate.replace_extension(".crt"))}});
        if (!LOADED.ok( )) {
            throw std::runtime_error(LOADED.ToString( ));
        }
    }

    const auto VALID = provider->ValidateCredentials( );
    if (!VALID.ok( )) {
        throw std::runtime_error(VALID.ToString( ));
    }
    return provider;
}

void verify_bad_material(const patchbay::transport::PeerTlsMaterial &original) {
    auto must_reject = [](const patchbay::transport::PeerTlsMaterial &invalid) {
        try {
            static_cast<void>(
                patchbay::transport::make_peer_tls_credentials(invalid));
        } catch (const std::invalid_argument &) {
            return;
        }
        throw std::runtime_error("invalid TLS input produced credentials");
    };
    for (auto member :
         {&patchbay::transport::PeerTlsMaterial::trusted_roots,
          &patchbay::transport::PeerTlsMaterial::private_key,
          &patchbay::transport::PeerTlsMaterial::certificate_chain}) {
        auto invalid = original;
        (invalid.*member).clear( );
        must_reject(invalid);
        invalid.*member = "malformed PEM";
        must_reject(invalid);
    }
}

grpc_tls_version parse_tls_version(std::string_view protocol) {
    if (protocol == "1.3") {
        return TLS1_3;
    }
    if (protocol == "1.2") {
        return TLS1_2;
    }
    throw std::invalid_argument("expected TLS version 1.2 or 1.3");
}

/* require a verified client certificate and report the selected port. */
std::shared_ptr<grpc::ServerCredentials> credentials_for_listener(
    const std::filesystem::path &root, const std::filesystem::path &identity,
    grpc_tls_version version) {
    if (version == TLS1_3) {
        return patchbay::transport::make_peer_tls_credentials(
                   read_tls_material(root, identity))
            .listener;
    }
    const auto PROVIDER = load_provider(root, identity);
    auto       options =
        grpc::experimental::TlsServerCredentialsOptions::Create(PROVIDER);
    if (!options.ok( )) {
        throw std::runtime_error("cannot make TLS 1.2 control listener");
    }
    options->set_root_certificate_provider(PROVIDER);
    options->set_cert_request_type(
        GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY);
    options->set_min_tls_version(TLS1_2);
    options->set_max_tls_version(TLS1_2);
    return grpc::experimental::TlsServerCredentials(*options);
}

void serve(const std::string &endpoint, const std::filesystem::path &root,
           const std::filesystem::path &identity, grpc_tls_version version) {
    ProbeService        service;
    grpc::ServerBuilder builder;
    int                 port = 0;
    builder.AddListeningPort(
        endpoint, credentials_for_listener(root, identity, version), &port);
    builder.RegisterService(&service);
    const auto SERVER = builder.BuildAndStart( );
    if (!SERVER || port == 0) {
        throw std::runtime_error("could not start server at " + endpoint);
    }
    std::cout << port << '\n' << std::flush;
    SERVER->Wait( );
}

std::shared_ptr<grpc::ChannelCredentials> client_credentials(
    const std::filesystem::path &root, const std::filesystem::path &identity,
    std::string_view protocol) {
    if (protocol == "1.3" && identity != "-") {
        const auto MATERIAL = read_tls_material(root, identity);
        if (identity.filename( ) == "client") {
            verify_bad_material(MATERIAL);
        }
        return patchbay::transport::make_peer_tls_credentials(MATERIAL).dialer;
    }
    if (protocol == "plain") {
        return grpc::InsecureChannelCredentials( );
    }
    const auto PROVIDER = load_provider(root, identity);
    grpc::experimental::TlsChannelCredentialsOptions options;
    options.set_root_certificate_provider(PROVIDER);
    if (identity != "-") {
        options.set_identity_certificate_provider(PROVIDER);
    }
    options.set_verify_server_certs(true);
    options.set_certificate_verifier(
        std::make_shared<grpc::experimental::HostNameCertificateVerifier>( ));
    const auto VERSION = parse_tls_version(protocol);
    options.set_min_tls_version(VERSION);
    if (VERSION == TLS1_2) {
        options.set_max_tls_version(TLS1_2);
    }
    return grpc::experimental::TlsCredentials(options);
}

void call(const std::string &target, const std::filesystem::path &root,
          const std::filesystem::path &identity, std::string_view protocol) {
    const auto STUB = qualification::PeerProbe::NewStub(grpc::CreateChannel(
        target, client_credentials(root, identity, protocol)));
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now( ) + RPC_TIMEOUT);
    qualification::CheckReply reply;
    const auto                STATUS =
        STUB->Check(&context, qualification::CheckRequest{ }, &reply);
    std::cout << STATUS.error_code( ) << ' ' << STATUS.error_message( ) << '\n';
    if (STATUS.ok( )) {
        std::cout << reply.peer_dns( ) << '\n';
    }
}

}  // namespace

int main(int argc, char *argv[]) {
    try {
        const std::span ARGS(argv, static_cast<std::size_t>(argc));
        if (ARGS.size( ) == ARG_COUNT) {
            patchbay::transport::test::initialize_probe_tls( );
            const std::string_view OPERATION(ARGS[1]);
            if (OPERATION == "serve") {
                serve(ARGS[2], ARGS[ROOT_ARG], ARGS[4],
                      parse_tls_version(ARGS[PROTOCOL_ARG]));
                return 0;
            }
            if (OPERATION == "call") {
                call(ARGS[2], ARGS[ROOT_ARG], ARGS[4], ARGS[PROTOCOL_ARG]);
                return 0;
            }
        }

        std::cerr
            << "usage: probe serve|call endpoint root.crt identity protocol\n";
        return 2;
    } catch (const std::exception &error) {
        std::cerr << error.what( ) << '\n';
        return 1;
    }
}
