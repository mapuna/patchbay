/*
 * nest authenticated ML-KEM-768 layers under a fixed datagram size.
 * remove one layer at a time and replace the discarded tail with fresh
 * padding. record authenticated encapsulations until their expiry.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <openssl/evp.h>
#include <openssl/pem.h>
#include <sodium.h>

#include <algorithm>
#include <patchbay/anonymity/packet.hpp>
#include <ranges>
#include <stdexcept>

namespace patchbay::anonymity {
namespace {

constexpr std::size_t KEM_BYTES = 1088;
constexpr std::size_t NONCE_BYTES =
    crypto_aead_xchacha20poly1305_ietf_NPUBBYTES;
constexpr std::size_t TAG_BYTES     = crypto_aead_xchacha20poly1305_ietf_ABYTES;
constexpr std::size_t COMMAND_BYTES = 12;
constexpr std::size_t LAYER_BYTES =
    KEM_BYTES + NONCE_BYTES + TAG_BYTES + COMMAND_BYTES;
constexpr std::uint64_t                 LIFETIME           = 60;
constexpr std::uint64_t                 ALLOWED_CLOCK_SKEW = 5;
constexpr unsigned int                  BYTE_MASK          = 255U;
constexpr std::array<unsigned char, 18> DOMAIN{'p', 'a', 't', 'c', 'h', 'b',
                                               'a', 'y', '-', 'm', 'i', 'x',
                                               '-', 'v', '1', '-', 'u', 'p'};
static_assert(PAYLOAD_BYTES + MAX_HOPS * LAYER_BYTES <= CELL_BYTES);

using KeyContext = std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)>;

struct Secret {
    Secret( )                                         = default;
    Secret(const Secret&)                             = delete;
    Secret& operator=(const Secret&)                  = delete;
    Secret(Secret&&)                                  = delete;
    Secret&                       operator=(Secret&&) = delete;
    std::array<unsigned char, 32> bytes{ };
    ~Secret( ) { sodium_memzero(bytes.data( ), bytes.size( )); }
};

[[nodiscard]] auto native(std::span<const std::byte> bytes) {
    // the crypto api reads the byte array as an unsigned character sequence.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    return reinterpret_cast<const unsigned char*>(bytes.data( ));
}

[[nodiscard]] auto writable(std::span<std::byte> bytes) {
    // the crypto api writes the byte array as an unsigned character sequence.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    return reinterpret_cast<unsigned char*>(bytes.data( ));
}

void initialize( ) {
    static const int STATUS = sodium_init( );
    if (STATUS < 0) {
        throw std::runtime_error("could not initialize mix packet crypto");
    }
}

void pack(std::span<std::byte> bytes, std::uint64_t value) {
    for (auto& byte : bytes) {
        byte = static_cast<std::byte>(value & BYTE_MASK);
        value >>= 8U;
    }
}

[[nodiscard]] std::uint64_t unpack(std::span<const std::byte> bytes) {
    std::uint64_t value = 0;
    for (const auto BYTE : bytes | std::views::reverse) {
        value = (value << 8U) | std::to_integer<unsigned int>(BYTE);
    }
    return value;
}

void layer_key(Secret& key, const Secret& shared) {
    if (crypto_generichash(key.bytes.data( ), key.bytes.size( ), DOMAIN.data( ),
                           DOMAIN.size( ), shared.bytes.data( ),
                           shared.bytes.size( )) != 0) {
        throw std::runtime_error("could not derive mix layer key");
    }
}

[[nodiscard]] Cell wrap(const Hop& hop, const Cell& inner, std::size_t size,
                        std::uint32_t next, std::uint64_t expires) {
    Cell packet;
    randombytes_buf(packet.data( ), packet.size( ));
    auto             wire = std::span(packet);
    const KeyContext CTX(
        EVP_PKEY_CTX_new_from_pkey(nullptr, hop.key.get( ), nullptr),
        EVP_PKEY_CTX_free);
    Secret      shared;
    std::size_t kem_size    = KEM_BYTES;
    std::size_t secret_size = shared.bytes.size( );
    if (!CTX || EVP_PKEY_encapsulate_init(CTX.get( ), nullptr) != 1 ||
        EVP_PKEY_encapsulate(CTX.get( ), writable(wire.first<KEM_BYTES>( )),
                             &kem_size, shared.bytes.data( ),
                             &secret_size) != 1 ||
        kem_size != KEM_BYTES || secret_size != shared.bytes.size( )) {
        throw std::runtime_error("could not encapsulate mix layer key");
    }
    Secret key;
    layer_key(key, shared);
    Cell plaintext;
    auto bytes = std::span(plaintext);
    pack(bytes.first<4>( ), next);
    pack(bytes.subspan<4, 8>( ), expires);
    std::ranges::copy(std::span(inner).first(size),
                      bytes.begin( ) + COMMAND_BYTES);
    if (crypto_aead_xchacha20poly1305_ietf_encrypt(
            writable(wire.subspan<KEM_BYTES + NONCE_BYTES>( )), nullptr,
            native(bytes), size + COMMAND_BYTES, DOMAIN.data( ), DOMAIN.size( ),
            nullptr, native(wire.subspan<KEM_BYTES, NONCE_BYTES>( )),
            key.bytes.data( )) != 0) {
        throw std::runtime_error("could not seal mix packet");
    }
    sodium_memzero(plaintext.data( ), plaintext.size( ));
    return packet;
}

}  // namespace

KemKey load_kem_key(const std::string& filename, bool private_key) {
    initialize( );
    const std::unique_ptr<BIO, decltype(&BIO_free)> INPUT(
        BIO_new_file(filename.c_str( ), "r"), BIO_free);
    if (!INPUT) {
        throw std::invalid_argument("could not open mix key file");
    }
    KemKey key(
        private_key
            ? PEM_read_bio_PrivateKey(INPUT.get( ), nullptr, nullptr, nullptr)
            : PEM_read_bio_PUBKEY(INPUT.get( ), nullptr, nullptr, nullptr),
        EVP_PKEY_free);
    if (!key || EVP_PKEY_is_a(key.get( ), "ML-KEM-768") != 1) {
        throw std::invalid_argument("could not load ML-KEM-768 mix key");
    }
    return key;
}

std::uint64_t unix_seconds( ) {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now( ).time_since_epoch( ))
            .count( ));
}

Cell seal(std::span<const Hop> route, const Payload& payload, bool cover,
          std::uint64_t now) {
    if (route.empty( ) || route.size( ) > MAX_HOPS ||
        now > UINT64_MAX - LIFETIME) {
        throw std::invalid_argument("could not use mix route");
    }
    initialize( );
    Cell packet{ };
    std::ranges::copy(payload, packet.begin( ));
    std::uint32_t next = cover ? DROP : DELIVER;
    std::size_t   size = PAYLOAD_BYTES;
    for (const auto& hop : route | std::views::reverse) {
        if (hop.id == DELIVER || hop.id == DROP || !hop.key) {
            throw std::invalid_argument("invalid mix hop");
        }
        packet = wrap(hop, packet, size, next, now + LIFETIME);
        next   = hop.id;
        size += LAYER_BYTES;
    }
    return packet;
}

Payload delivery_payload(const OpenedCell& cell) {
    if (cell.next != DELIVER) {
        throw std::invalid_argument("mix cell has no delivery payload");
    }
    Payload payload;
    std::ranges::copy(std::span(cell.packet).first<PAYLOAD_BYTES>( ),
                      payload.begin( ));
    return payload;
}

PacketReceiver::PacketReceiver(KemKey private_key, std::size_t replay_capacity)
    : key(std::move(private_key)), capacity(replay_capacity) {
    if (!key || capacity == 0) {
        throw std::invalid_argument("invalid mix receiver");
    }
    initialize( );
}

std::optional<OpenedCell> PacketReceiver::open(const Cell&   packet,
                                               std::uint64_t now) {
    // a wall-clock rollback must not revive an encapsulation after eviction.
    last_time = std::max(last_time, now);
    while (!expiry.empty( ) && expiry.begin( )->first < last_time) {
        replay.erase(expiry.begin( )->second);
        expiry.erase(expiry.begin( ));
    }
    const auto WIRE = std::span(packet);
    ReplayId   id;
    crypto_hash_sha256(writable(id), native(WIRE), KEM_BYTES);
    if (replay.size( ) == capacity || replay.contains(id)) {
        return std::nullopt;
    }
    const KeyContext CTX(
        EVP_PKEY_CTX_new_from_pkey(nullptr, key.get( ), nullptr),
        EVP_PKEY_CTX_free);
    Secret      shared;
    std::size_t secret_size = shared.bytes.size( );
    if (!CTX || EVP_PKEY_decapsulate_init(CTX.get( ), nullptr) != 1 ||
        EVP_PKEY_decapsulate(CTX.get( ), shared.bytes.data( ), &secret_size,
                             native(WIRE), KEM_BYTES) != 1 ||
        secret_size != shared.bytes.size( )) {
        return std::nullopt;
    }
    Secret layer;
    layer_key(layer, shared);
    Cell plaintext;
    auto bytes = std::span(plaintext);
    for (std::size_t depth = 0; depth < MAX_HOPS; ++depth) {
        const auto SIZE = PAYLOAD_BYTES + depth * LAYER_BYTES;
        if (crypto_aead_xchacha20poly1305_ietf_decrypt(
                writable(bytes), nullptr, nullptr,
                native(WIRE.subspan<KEM_BYTES + NONCE_BYTES>( )),
                SIZE + COMMAND_BYTES + TAG_BYTES, DOMAIN.data( ),
                DOMAIN.size( ), native(WIRE.subspan<KEM_BYTES, NONCE_BYTES>( )),
                layer.bytes.data( )) != 0) {
            continue;
        }
        const auto NEXT = static_cast<std::uint32_t>(unpack(bytes.first<4>( )));
        const auto EXPIRES  = unpack(bytes.subspan<4, 8>( ));
        const bool TERMINAL = NEXT == DELIVER || NEXT == DROP;
        if (EXPIRES < last_time ||
            EXPIRES - last_time > LIFETIME + ALLOWED_CLOCK_SKEW ||
            TERMINAL != (depth == 0)) {
            sodium_memzero(plaintext.data( ), plaintext.size( ));
            return std::nullopt;
        }
        const auto ITEM = expiry.emplace(EXPIRES, id);
        try {
            replay.emplace(id, EXPIRES);
        } catch (...) {
            expiry.erase(ITEM);
            throw;
        }
        OpenedCell opened{.next = NEXT, .packet = {}};
        if (NEXT != DROP) {
            randombytes_buf(opened.packet.data( ), opened.packet.size( ));
            std::ranges::copy(bytes.subspan(COMMAND_BYTES, SIZE),
                              opened.packet.begin( ));
        }
        sodium_memzero(plaintext.data( ), plaintext.size( ));
        return opened;
    }
    return std::nullopt;
}

}  // namespace patchbay::anonymity
