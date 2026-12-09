/*
 * publish a fixed-size, signed snapshot of every chat feed to every
 * terminal. entry peers cache the same snapshot without opening or
 * requesting a participant's mailbox.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_MIX_FEED_HPP
#define PATCHBAY_EXAMPLE_CHAT_MIX_FEED_HPP

#include <openssl/evp.h>
#include <openssl/pem.h>

#include <mutex>
#include <ranges>
#include <thread>

#include "chat_privacy_protocol.hpp"
#include "chat_socket.hpp"

namespace patchbay::chat::mix {

constexpr std::size_t STAMP_BYTES     = 8;
constexpr std::size_t SIGNATURE_BYTES = 3309;
constexpr std::size_t BODY_BYTES =
    STAMP_BYTES + privacy::MAX_DEVICES * PRIVATE_SLOT_BYTES;
constexpr std::uint64_t MAX_FEED_AGE = 8'000;
using Bulletin   = std::array<unsigned char, BODY_BYTES + SIGNATURE_BYTES>;
using SigningKey = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;

[[nodiscard]] inline SigningKey load_signing_key(const char* filename,
                                                 bool        signer) {
    const std::unique_ptr<BIO, decltype(&BIO_free)> INPUT(
        BIO_new_file(filename, "r"), BIO_free);
    SigningKey key(INPUT
                       ? (signer ? PEM_read_bio_PrivateKey(
                                       INPUT.get( ), nullptr, nullptr, nullptr)
                                 : PEM_read_bio_PUBKEY(INPUT.get( ), nullptr,
                                                       nullptr, nullptr))
                       : nullptr,
                   EVP_PKEY_free);
    if (!key || EVP_PKEY_is_a(key.get( ), "ML-DSA-65") != 1) {
        throw std::invalid_argument("could not load mix feed signing key");
    }
    return key;
}

[[nodiscard]] inline std::uint64_t milliseconds_now( ) {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now( ).time_since_epoch( ))
            .count( ));
}

inline void sign_bulletin(Bulletin& bulletin, const SigningKey& key,
                          std::uint64_t timestamp) {
    auto bytes = std::span(bulletin);
    for (auto& byte : bytes.first<STAMP_BYTES>( )) {
        byte = static_cast<unsigned char>(timestamp & 255U);
        timestamp >>= 8U;
    }
    const std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> CTX(
        EVP_MD_CTX_new( ), EVP_MD_CTX_free);
    std::size_t size = SIGNATURE_BYTES;
    if (!CTX ||
        EVP_DigestSignInit(CTX.get( ), nullptr, nullptr, nullptr, key.get( )) !=
            1 ||
        EVP_DigestSign(CTX.get( ), bytes.subspan<BODY_BYTES>( ).data( ), &size,
                       bytes.data( ), BODY_BYTES) != 1 ||
        size != SIGNATURE_BYTES) {
        throw std::runtime_error("could not sign mix feed");
    }
}

[[nodiscard]] inline std::optional<std::uint64_t> verify_bulletin(
    const Bulletin& bulletin, const SigningKey& key, std::uint64_t previous) {
    const auto    BYTES     = std::span(bulletin);
    std::uint64_t timestamp = 0;
    for (const auto BYTE : BYTES.first<STAMP_BYTES>( ) | std::views::reverse) {
        timestamp = (timestamp << 8U) | BYTE;
    }
    const auto NOW = milliseconds_now( );
    if (timestamp <= previous || timestamp > NOW + 5'000 ||
        (timestamp < NOW && NOW - timestamp > MAX_FEED_AGE)) {
        return std::nullopt;
    }
    const std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> CTX(
        EVP_MD_CTX_new( ), EVP_MD_CTX_free);
    if (!CTX ||
        EVP_DigestVerifyInit(CTX.get( ), nullptr, nullptr, nullptr,
                             key.get( )) != 1 ||
        EVP_DigestVerify(CTX.get( ), BYTES.subspan<BODY_BYTES>( ).data( ),
                         SIGNATURE_BYTES, BYTES.data( ), BODY_BYTES) != 1) {
        return std::nullopt;
    }
    return timestamp;
}

template <typename Bytes, typename Transfer>
[[nodiscard]] bool transfer_bulletin(int fd, short events, Bytes bytes,
                                     const Transfer& transfer) {
    const auto DEADLINE = Clock::now( ) + IO_TIMEOUT;
    while (!bytes.empty( ) && Clock::now( ) < DEADLINE) {
        const auto COUNT = transfer(bytes.data( ), bytes.size( ));
        if (COUNT > 0) {
            bytes = bytes.subspan(static_cast<std::size_t>(COUNT));
        } else if (COUNT == 0 ||
                   (errno != EINTR && errno != EAGAIN &&
                    errno != EWOULDBLOCK) ||
                   !socket_ready(fd, events, DEADLINE)) {
            return false;
        }
    }
    return bytes.empty( );
}

[[nodiscard]] inline bool read_bulletin(const Channel& channel,
                                        Bulletin&      bulletin) {
    const int FD = channel.native_handle( );
    return transfer_bulletin(FD, POLLIN, std::span<unsigned char>(bulletin),
                             [FD](unsigned char* data, std::size_t size) {
                                 return ::recv(FD, data, size, 0);
                             });
}

class FeedCache {
public:
    void update(Bulletin bulletin) {
        const std::scoped_lock LOCK(mutex);
        latest = std::move(bulletin);
    }

    void serve_to(Channel& channel, const std::stop_token& stop) const {
        const int FD = channel.native_handle( );
        while (!stop.stop_requested( )) {
            Bulletin copy;
            {
                const std::scoped_lock LOCK(mutex);
                copy = latest;
            }
            const auto UNTIL = Clock::now( ) + POLL_INTERVAL;
            if (!transfer_bulletin(
                    FD, POLLOUT, std::span<const unsigned char>(copy),
                    [FD](const unsigned char* data, std::size_t size) {
                        return ::send(FD, data, size, MSG_NOSIGNAL);
                    })) {
                return;
            }
            std::this_thread::sleep_until(UNTIL);
        }
    }

private:
    mutable std::mutex mutex;
    Bulletin           latest{ };
};

inline void mirror_feed(const std::stop_token& stop,
                        const std::string& upstream, FeedCache& cache) {
    while (!stop.stop_requested( )) {
        const auto CHANNEL = dial(upstream);
        Bulletin   bulletin;
        while (!stop.stop_requested( ) && CHANNEL &&
               read_bulletin(*CHANNEL, bulletin)) {
            cache.update(std::move(bulletin));
        }
        std::this_thread::sleep_for(POLL_INTERVAL);
    }
}

}  // namespace patchbay::chat::mix

#endif
