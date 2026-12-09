/*
 * supply the chat ratchets with openssl post-quantum primitives and
 * libsodium symmetric cryptography. derive separate keys for chains,
 * reject invalid peer keys or ciphertext, and erase temporary key bytes.
 * the caller owns the ratchet state, framing, and verified peer identity.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_RATCHET_CRYPTO_HPP
#define PATCHBAY_EXAMPLE_CHAT_RATCHET_CRYPTO_HPP

#include <openssl/core_names.h>
#include <openssl/evp.h>
#include <openssl/params.h>
#include <sodium.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace patchbay::chat::ratchet {

inline constexpr auto KEY_BYTES           = std::size_t{32};
inline constexpr auto MAX_PLAINTEXT_BYTES = std::size_t{4096};
inline constexpr auto NONCE_BYTES =
    crypto_aead_xchacha20poly1305_ietf_NPUBBYTES;
inline constexpr auto TAG_BYTES = crypto_aead_xchacha20poly1305_ietf_ABYTES;
inline constexpr std::string_view ROOT_CONTEXT = "patchbay-chat/kem-v2/root";

static_assert(KEY_BYTES == crypto_auth_hmacsha256_KEYBYTES);
static_assert(KEY_BYTES == crypto_auth_hmacsha256_BYTES);
static_assert(KEY_BYTES == crypto_kdf_hkdf_sha256_KEYBYTES);
static_assert(KEY_BYTES == crypto_aead_xchacha20poly1305_ietf_KEYBYTES);

/* move a secret out of its old storage and wipe both copies on destruction. */
template <std::size_t Size>
class Secret {
public:
    Secret( )                        = default;
    Secret(const Secret&)            = delete;
    Secret& operator=(const Secret&) = delete;

    Secret(Secret&& other) noexcept : bytes(other.bytes) { other.clear( ); }
    Secret& operator=(Secret&& other) noexcept {
        if (this != &other) {
            bytes = other.bytes;
            other.clear( );
        }
        return *this;
    }
    ~Secret( ) { clear( ); }

    [[nodiscard]] std::span<unsigned char, Size>       view( ) { return bytes; }
    [[nodiscard]] std::span<const unsigned char, Size> view( ) const {
        return bytes;
    }

private:
    void clear( ) noexcept { sodium_memzero(bytes.data( ), bytes.size( )); }

    std::array<unsigned char, Size> bytes{ };
};

inline constexpr std::size_t KEM_PUBLIC_KEY_BYTES     = 1184;
inline constexpr std::size_t KEM_CIPHERTEXT_BYTES     = 1088;
inline constexpr std::size_t SIGNING_PUBLIC_KEY_BYTES = 1952;
using Key                                             = Secret<KEY_BYTES>;
using Context       = std::array<unsigned char, KEY_BYTES>;
using Bytes         = std::span<const unsigned char>;
using KemSeed       = Secret<64>;
using KemPublicKey  = std::array<unsigned char, KEM_PUBLIC_KEY_BYTES>;
using KemCiphertext = std::array<unsigned char, KEM_CIPHERTEXT_BYTES>;
using SigningKey    = Secret<KEY_BYTES>;
using VerifyKey     = std::array<unsigned char, SIGNING_PUBLIC_KEY_BYTES>;
inline constexpr std::size_t SIGNATURE_BYTES = 3309;
using Signature = std::array<unsigned char, SIGNATURE_BYTES>;

using ProviderKey = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;
using KeyContext  = std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)>;
using DigestContext = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
inline constexpr auto KEM                 = "ML-KEM-768";
inline constexpr auto SIGNATURE_ALGORITHM = "ML-DSA-65";

struct KemKeyPair {
    KemPublicKey public_key{ };
    KemSeed      private_key;
};

struct Encapsulation {
    KemCiphertext ciphertext{ };
    Key           shared;
};

struct SigningPair {
    VerifyKey  public_key{ };
    SigningKey private_key;
};

struct RootStep {
    Key root_key;
    Key chain_key;
};

struct ChainStep {
    Key chain_key;
    Key message_key;
};

inline void initialize( ) {
    static const int STATUS = sodium_init( );
    if (STATUS < 0) {
        throw std::runtime_error("could not initialize libsodium");
    }
}

template <typename SecretType>
[[nodiscard]] SecretType random_secret( ) {
    initialize( );
    SecretType secret;
    randombytes_buf(secret.view( ).data( ), secret.view( ).size( ));
    return secret;
}

[[nodiscard]] inline ProviderKey import_key(const char* algorithm,
                                            int selection, const char* name,
                                            std::span<unsigned char> bytes) {
    const KeyContext CTX(
        EVP_PKEY_CTX_new_from_name(nullptr, algorithm, nullptr),
        EVP_PKEY_CTX_free);
    if (!CTX || EVP_PKEY_fromdata_init(CTX.get( )) != 1) {
        throw std::runtime_error("post-quantum key provider unavailable");
    }
    // fromdata reads the input bytes. the openssl parameter api uses void*.
    std::array params{
        OSSL_PARAM_construct_octet_string(name, bytes.data( ), bytes.size( )),
        OSSL_PARAM_construct_end( )};
    EVP_PKEY*  key = nullptr;
    const bool IMPORTED =
        EVP_PKEY_fromdata(CTX.get( ), &key, selection, params.data( )) == 1;
    ProviderKey result(key, EVP_PKEY_free);
    if (!IMPORTED) {
        result.reset( );
    }
    return result;
}

template <typename Public>
[[nodiscard]] Public export_public(const ProviderKey& key) {
    Public      bytes{ };
    std::size_t length = 0;
    if (!key ||
        EVP_PKEY_get_octet_string_param(key.get( ), OSSL_PKEY_PARAM_PUB_KEY,
                                        bytes.data( ), bytes.size( ),
                                        &length) != 1 ||
        length != bytes.size( )) {
        throw std::runtime_error("could not export post-quantum public key");
    }
    return bytes;
}

[[nodiscard]] inline KemKeyPair generate_kem( ) {
    auto       seed = random_secret<KemSeed>( );
    const auto KEY  = import_key(KEM, EVP_PKEY_KEYPAIR,
                                 OSSL_PKEY_PARAM_ML_KEM_SEED, seed.view( ));
    return {.public_key  = export_public<KemPublicKey>(KEY),
            .private_key = std::move(seed)};
}

[[nodiscard]] inline std::optional<Encapsulation> encapsulate(
    const KemPublicKey& public_key) {
    auto       bytes = public_key;
    const auto KEY =
        import_key(KEM, EVP_PKEY_PUBLIC_KEY, OSSL_PKEY_PARAM_PUB_KEY, bytes);
    if (!KEY) {
        return std::nullopt;
    }
    const KeyContext CTX(
        EVP_PKEY_CTX_new_from_pkey(nullptr, KEY.get( ), nullptr),
        EVP_PKEY_CTX_free);
    Encapsulation result;
    auto          ciphertext_size = result.ciphertext.size( );
    auto          shared_size     = result.shared.view( ).size( );
    if (!CTX || EVP_PKEY_encapsulate_init(CTX.get( ), nullptr) != 1 ||
        EVP_PKEY_encapsulate(CTX.get( ), result.ciphertext.data( ),
                             &ciphertext_size, result.shared.view( ).data( ),
                             &shared_size) != 1 ||
        ciphertext_size != result.ciphertext.size( ) ||
        shared_size != KEY_BYTES) {
        return std::nullopt;
    }
    return result;
}

[[nodiscard]] inline Key decapsulate(KemSeed&             seed,
                                     const KemCiphertext& ciphertext) {
    const auto       KEY = import_key(KEM, EVP_PKEY_KEYPAIR,
                                      OSSL_PKEY_PARAM_ML_KEM_SEED, seed.view( ));
    const KeyContext CTX(
        EVP_PKEY_CTX_new_from_pkey(nullptr, KEY.get( ), nullptr),
        EVP_PKEY_CTX_free);
    Key  shared;
    auto length = shared.view( ).size( );
    // ml-kem implicitly rejects invalid ciphertext. the message aead then
    // fails.
    if (!KEY || !CTX || EVP_PKEY_decapsulate_init(CTX.get( ), nullptr) != 1 ||
        EVP_PKEY_decapsulate(CTX.get( ), shared.view( ).data( ), &length,
                             ciphertext.data( ), ciphertext.size( )) != 1 ||
        length != KEY_BYTES) {
        throw std::runtime_error("could not decapsulate ratchet key");
    }
    return shared;
}

[[nodiscard]] inline ProviderKey signing_key(SigningKey& seed) {
    auto key = import_key(SIGNATURE_ALGORITHM, EVP_PKEY_KEYPAIR,
                          OSSL_PKEY_PARAM_ML_DSA_SEED, seed.view( ));
    if (!key) {
        throw std::runtime_error("could not import room signing key");
    }
    return key;
}

[[nodiscard]] inline SigningPair generate_signing_pair( ) {
    auto seed = random_secret<SigningKey>( );
    return {.public_key  = export_public<VerifyKey>(signing_key(seed)),
            .private_key = std::move(seed)};
}

[[nodiscard]] inline ProviderKey verifying_key(const VerifyKey& public_key) {
    auto bytes = public_key;
    auto key   = import_key(SIGNATURE_ALGORITHM, EVP_PKEY_PUBLIC_KEY,
                            OSSL_PKEY_PARAM_PUB_KEY, bytes);
    if (!key) {
        throw std::invalid_argument("invalid room verification key");
    }
    return key;
}

[[nodiscard]] inline Signature sign(const ProviderKey& key, Bytes message) {
    const DigestContext CTX(EVP_MD_CTX_new( ), EVP_MD_CTX_free);
    Signature           signature{ };
    auto                length = signature.size( );
    if (!CTX ||
        EVP_DigestSignInit(CTX.get( ), nullptr, nullptr, nullptr, key.get( )) !=
            1 ||
        EVP_DigestSign(CTX.get( ), signature.data( ), &length, message.data( ),
                       message.size( )) != 1 ||
        length != signature.size( )) {
        throw std::runtime_error("could not sign room message");
    }
    return signature;
}

[[nodiscard]] inline bool verify(const ProviderKey& key, Bytes signature,
                                 Bytes message) {
    const DigestContext CTX(EVP_MD_CTX_new( ), EVP_MD_CTX_free);
    if (!CTX || EVP_DigestVerifyInit(CTX.get( ), nullptr, nullptr, nullptr,
                                     key.get( )) != 1) {
        throw std::runtime_error(
            "could not initialize room signature verification");
    }
    return EVP_DigestVerify(CTX.get( ), signature.data( ), signature.size( ),
                            message.data( ), message.size( )) == 1;
}

/* mix a fresh kem result into the current root and split the hkdf output. */
[[nodiscard]] inline RootStep advance_root(const Key& root_key,
                                           const Key& shared_secret) {
    initialize( );
    Key                   extracted;
    Secret<2 * KEY_BYTES> expanded;
    if (crypto_kdf_hkdf_sha256_extract(
            extracted.view( ).data( ), root_key.view( ).data( ), KEY_BYTES,
            shared_secret.view( ).data( ), KEY_BYTES) != 0 ||
        crypto_kdf_hkdf_sha256_expand(
            expanded.view( ).data( ), expanded.view( ).size( ),
            ROOT_CONTEXT.data( ), ROOT_CONTEXT.size( ),
            extracted.view( ).data( )) != 0) {
        throw std::runtime_error(
            "could not derive ratchet root and chain keys");
    }
    RootStep next;
    std::ranges::copy(expanded.view( ).first<KEY_BYTES>( ),
                      next.root_key.view( ).begin( ));
    std::ranges::copy(expanded.view( ).last<KEY_BYTES>( ),
                      next.chain_key.view( ).begin( ));
    return next;
}

/* use the double ratchet's distinct hmac inputs for the message and chain. */
[[nodiscard]] inline ChainStep advance_chain(const Key& chain_key) {
    initialize( );
    constexpr std::array<unsigned char, 1> MESSAGE_INPUT{0x01};
    constexpr std::array<unsigned char, 1> CHAIN_INPUT{0x02};
    ChainStep                              next;
    if (crypto_auth_hmacsha256(next.message_key.view( ).data( ),
                               MESSAGE_INPUT.data( ), MESSAGE_INPUT.size( ),
                               chain_key.view( ).data( )) != 0 ||
        crypto_auth_hmacsha256(next.chain_key.view( ).data( ),
                               CHAIN_INPUT.data( ), CHAIN_INPUT.size( ),
                               chain_key.view( ).data( )) != 0) {
        throw std::runtime_error(
            "could not derive ratchet message and chain keys");
    }
    return next;
}

/* prefix the nonce and authenticate the caller's canonical header bytes. */
[[nodiscard]] inline std::vector<unsigned char> seal(const Key& key,
                                                     Bytes      plaintext,
                                                     Bytes associated_data) {
    if (plaintext.size( ) > MAX_PLAINTEXT_BYTES) {
        throw std::invalid_argument("ratchet plaintext is too large");
    }
    initialize( );
    std::vector<unsigned char> framed(NONCE_BYTES + plaintext.size( ) +
                                      TAG_BYTES);
    auto                       frame = std::span(framed);
    randombytes_buf(frame.first<NONCE_BYTES>( ).data( ), NONCE_BYTES);
    if (crypto_aead_xchacha20poly1305_ietf_encrypt(
            frame.subspan<NONCE_BYTES>( ).data( ), nullptr, plaintext.data( ),
            plaintext.size( ), associated_data.data( ), associated_data.size( ),
            nullptr, frame.data( ), key.view( ).data( )) != 0) {
        throw std::runtime_error("could not seal ratchet message");
    }
    return framed;
}

[[nodiscard]] inline std::optional<std::vector<unsigned char>> open(
    const Key& key, Bytes frame, Bytes associated_data) {
    if (frame.size( ) < NONCE_BYTES + TAG_BYTES ||
        frame.size( ) > NONCE_BYTES + TAG_BYTES + MAX_PLAINTEXT_BYTES) {
        return std::nullopt;
    }
    initialize( );
    const auto                 CIPHERTEXT = frame.subspan<NONCE_BYTES>( );
    std::vector<unsigned char> plaintext(CIPHERTEXT.size( ) - TAG_BYTES);
    if (crypto_aead_xchacha20poly1305_ietf_decrypt(
            plaintext.data( ), nullptr, nullptr, CIPHERTEXT.data( ),
            CIPHERTEXT.size( ), associated_data.data( ),
            associated_data.size( ), frame.data( ), key.view( ).data( )) != 0) {
        return std::nullopt;
    }
    return plaintext;
}

}  // namespace patchbay::chat::ratchet

#endif
