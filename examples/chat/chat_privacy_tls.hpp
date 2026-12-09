/*
 * authenticate a terminal and gateway through the entry relay. restrict the
 * tls negotiation to the chat protocol and read or write complete records
 * within deadlines, regardless of how tcp splits the bytes.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_PRIVACY_TLS_HPP
#define PATCHBAY_EXAMPLE_CHAT_PRIVACY_TLS_HPP

#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <csignal>

#include "chat_socket.hpp"

namespace patchbay::chat::privacy {

using TlsContext  = std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)>;
using Certificate = std::unique_ptr<X509, decltype(&X509_free)>;
using Fingerprint = std::array<unsigned char, 32>;
inline constexpr std::array<unsigned char, 17> ALPN{
    16,  'p', 'b', 'c', 'h', 'a', 't', '-', 'g',
    'a', 't', 'e', 'w', 'a', 'y', '/', '1'};

inline constexpr std::array<unsigned char, 14> PEER_ALPN{
    13, 'p', 'b', 'c', 'h', 'a', 't', '-', 'p', 'e', 'e', 'r', '/', '1'};
enum class PrivacyTransport : std::uint8_t { SPLIT_PROXY, PEER_HOPPING };

[[nodiscard]] inline std::span<const unsigned char> alpn(
    PrivacyTransport mode) {
    return mode == PrivacyTransport::PEER_HOPPING
               ? std::span<const unsigned char>(PEER_ALPN)
               : std::span<const unsigned char>(ALPN);
}

struct TlsFiles {
    const char* ca;
    const char* certificate;
    const char* key;
};

inline void ignore_sigpipe( ) {
    struct sigaction disposition {};
    disposition.sa_handler = SIG_IGN;
    if (::sigemptyset(&disposition.sa_mask) != 0 ||
        ::sigaction(SIGPIPE, &disposition, nullptr) != 0) {
        throw std::runtime_error("could not configure private transport");
    }
}

template <PrivacyTransport Mode>
inline int select_alpn(SSL*, const unsigned char** protocol,
                       unsigned char* size, const unsigned char* offered,
                       unsigned int count, void*) {
    unsigned char* selected = nullptr;
    const auto     PROTOCOL = alpn(Mode);
    if (SSL_select_next_proto(&selected, size, PROTOCOL.data( ),
                              static_cast<unsigned int>(PROTOCOL.size( )),
                              offered, count) != OPENSSL_NPN_NEGOTIATED) {
        return SSL_TLSEXT_ERR_ALERT_FATAL;
    }
    *protocol = selected;
    return SSL_TLSEXT_ERR_OK;
}

[[nodiscard]] inline TlsContext tls_context(
    const TlsFiles& files, bool server,
    PrivacyTransport mode = PrivacyTransport::SPLIT_PROXY) {
    TlsContext context(
        SSL_CTX_new(server ? TLS_server_method( ) : TLS_client_method( )),
        SSL_CTX_free);
    if (!context) {
        throw std::runtime_error("could not initialize private tls");
    }
    auto* const CTX = context.get( );
    if (SSL_CTX_set_min_proto_version(CTX, TLS1_3_VERSION) != 1 ||
        SSL_CTX_set_max_proto_version(CTX, TLS1_3_VERSION) != 1 ||
        SSL_CTX_set1_groups_list(CTX, "MLKEM768") != 1 ||
        SSL_CTX_set1_sigalgs_list(CTX, "mldsa65") != 1 ||
        SSL_CTX_set_max_early_data(CTX, 0) != 1) {
        throw std::runtime_error("could not configure private tls policy");
    }
    const bool SPLIT = mode == PrivacyTransport::SPLIT_PROXY;
    if (((!server || SPLIT) &&
         SSL_CTX_load_verify_locations(CTX, files.ca, nullptr) != 1) ||
        ((server || SPLIT) &&
         (SSL_CTX_use_certificate_chain_file(CTX, files.certificate) != 1 ||
          SSL_CTX_use_PrivateKey_file(CTX, files.key, SSL_FILETYPE_PEM) != 1 ||
          SSL_CTX_check_private_key(CTX) != 1))) {
        throw std::runtime_error(
            "could not load private tls credentials or policy");
    }
    SSL_CTX_set_session_cache_mode(CTX, SSL_SESS_CACHE_OFF);
    if (server) {
        constexpr int REQUIRED =
            SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT;
        if (SSL_CTX_set_num_tickets(CTX, 0) != 1) {
            throw std::runtime_error(
                "could not disable private tls resumption");
        }
        SSL_CTX_set_verify(CTX, SPLIT ? REQUIRED : SSL_VERIFY_NONE, nullptr);
        SSL_CTX_set_alpn_select_cb(
            CTX,
            SPLIT ? select_alpn<PrivacyTransport::SPLIT_PROXY>
                  : select_alpn<PrivacyTransport::PEER_HOPPING>,
            nullptr);
    } else {
        SSL_CTX_set_verify(CTX, SSL_VERIFY_PEER, nullptr);
        const auto PROTOCOL = alpn(mode);
        if (SSL_CTX_set_alpn_protos(
                CTX, PROTOCOL.data( ),
                static_cast<unsigned int>(PROTOCOL.size( ))) != 0) {
            throw std::runtime_error(
                "could not configure private tls protocol");
        }
    }
    return context;
}

[[nodiscard]] inline Fingerprint fingerprint(const X509& certificate) {
    Fingerprint  digest{ };
    unsigned int size = 0;
    if (X509_digest(&certificate, EVP_sha256( ), digest.data( ), &size) != 1 ||
        size != digest.size( )) {
        throw std::runtime_error("could not identify private tls certificate");
    }
    return digest;
}

[[nodiscard]] inline Fingerprint certificate_fingerprint(const char* path) {
    using File = std::unique_ptr<BIO, decltype(&BIO_free)>;
    const File        FILE(BIO_new_file(path, "r"), BIO_free);
    const Certificate CERT(
        FILE ? PEM_read_bio_X509(FILE.get( ), nullptr, nullptr, nullptr)
             : nullptr,
        X509_free);
    if (!CERT) {
        throw std::runtime_error("could not read enrolled device certificate");
    }
    return fingerprint(*CERT);
}

/* the caller owns the socket and uses this tls stream on one thread. */
class TlsStream {
public:
    TlsStream(const TlsContext& context, int fd,
              PrivacyTransport mode = PrivacyTransport::SPLIT_PROXY)
        : connection(SSL_new(context.get( )), SSL_free),
          descriptor(fd),
          mode(mode) {
        if (!connection || SSL_set_fd(connection.get( ), descriptor) != 1) {
            throw std::runtime_error("could not open private tls stream");
        }
    }

    [[nodiscard]] bool connect(const char* name) const {
        auto* const SSL = connection.get( );
        SSL_set_hostflags(SSL, X509_CHECK_FLAG_NEVER_CHECK_SUBJECT |
                                   X509_CHECK_FLAG_NO_WILDCARDS);
        return SSL_set1_host(SSL, name) == 1 &&
               SSL_set_tlsext_host_name(SSL, name) == 1 &&
               retry(Clock::now( ) + IO_TIMEOUT,
                     [&] { return SSL_connect(SSL); }) &&
               authenticated( );
    }

    [[nodiscard]] bool accept( ) const {
        return retry(Clock::now( ) + IO_TIMEOUT,
                     [&] { return SSL_accept(connection.get( )); }) &&
               authenticated( );
    }

    [[nodiscard]] Fingerprint peer_fingerprint( ) const {
        const Certificate CERT(SSL_get1_peer_certificate(connection.get( )),
                               X509_free);
        if (!CERT) {
            throw std::runtime_error("private tls peer certificate missing");
        }
        return fingerprint(*CERT);
    }

    [[nodiscard]] bool read(std::span<unsigned char> bytes,
                            Clock::time_point        until) const {
        while (!bytes.empty( )) {
            std::size_t got = 0;
            if (!retry(until,
                       [&] {
                           return SSL_read_ex(connection.get( ), bytes.data( ),
                                              bytes.size( ), &got);
                       }) ||
                got == 0) {
                return false;
            }
            bytes = bytes.subspan(got);
        }
        return true;
    }

    [[nodiscard]] bool write(std::span<const unsigned char> bytes,
                             Clock::time_point              until) const {
        while (!bytes.empty( )) {
            std::size_t sent = 0;
            if (!retry(until,
                       [&] {
                           return SSL_write_ex(connection.get( ), bytes.data( ),
                                               bytes.size( ), &sent);
                       }) ||
                sent == 0) {
                return false;
            }
            bytes = bytes.subspan(sent);
        }
        return true;
    }

private:
    [[nodiscard]] bool authenticated( ) const {
        const unsigned char* protocol = nullptr;
        unsigned int         size     = 0;
        SSL_get0_alpn_selected(connection.get( ), &protocol, &size);
        return SSL_get_verify_result(connection.get( )) == X509_V_OK &&
               protocol != nullptr &&
               std::ranges::equal(std::span(protocol, size),
                                  alpn(mode).subspan<1>( ));
    }

    template <typename Operation>
    [[nodiscard]] bool retry(Clock::time_point until,
                             const Operation&  operation) const {
        while (Clock::now( ) < until) {
            ERR_clear_error( );
            const int RESULT = operation( );
            if (RESULT == 1) {
                return true;
            }
            const int ERROR = SSL_get_error(connection.get( ), RESULT);
            if (ERROR == SSL_ERROR_WANT_READ || ERROR == SSL_ERROR_WANT_WRITE) {
                const short EVENTS =
                    ERROR == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT;
                if (socket_ready(descriptor, EVENTS, until)) {
                    continue;
                }
            }
            break;
        }
        return false;
    }

    std::unique_ptr<SSL, decltype(&SSL_free)> connection;
    int                                       descriptor;
    PrivacyTransport                          mode;
};

}  // namespace patchbay::chat::privacy

#endif
