/*
 * maintain a two-ratchet direct channel for one verified conversation.
 * exchange fresh ml-kem keys on alternate turns and derive a key per message.
 * authenticate source headers, retain a bounded set of skipped keys, and
 * apply changes to the receiving chains only after decryption succeeds.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_RATCHET_HPP
#define PATCHBAY_EXAMPLE_CHAT_RATCHET_HPP

#include <cstdint>
#include <iterator>
#include <limits>
#include <list>
#include <ranges>
#include <utility>

#include "chat_ratchet_crypto.hpp"

namespace patchbay::chat::ratchet {

inline constexpr std::size_t KEM_HEADER_BYTES =
    KemPublicKey{ }.size( ) + KemCiphertext{ }.size( );
inline constexpr std::size_t HEADER_BYTES = KEM_HEADER_BYTES + 12;
inline constexpr std::size_t MAX_SKIPPED  = 128;
inline constexpr auto LAST_COUNTER = std::numeric_limits<std::uint32_t>::max( );

inline void put_counter(std::span<unsigned char, 4> output,
                        std::uint32_t               value) {
    constexpr std::uint32_t BYTE_MASK = 0xffU;
    for (auto& byte : std::views::reverse(output)) {
        byte = static_cast<unsigned char>(value & BYTE_MASK);
        value >>= 8U;
    }
}

[[nodiscard]] inline std::uint32_t get_counter(
    std::span<const unsigned char, 4> input) {
    std::uint32_t value = 0;
    for (const auto BYTE : input) {
        value = (value << 8U) | BYTE;
    }
    return value;
}

template <std::size_t Size>
[[nodiscard]] Secret<Size> copy_key(const Secret<Size>& key) {
    Secret<Size> copy;
    std::ranges::copy(key.view( ), copy.view( ).begin( ));
    return copy;
}

struct Header {
    KemPublicKey  public_key;
    KemCiphertext encapsulation;
    std::uint32_t epoch;
    std::uint32_t previous;
    std::uint32_t number;
};

[[nodiscard]] inline std::array<unsigned char, HEADER_BYTES> encode_header(
    const Header& header) {
    std::array<unsigned char, HEADER_BYTES> bytes{ };
    auto* const END = std::ranges::copy(header.public_key, bytes.begin( )).out;
    std::ranges::copy(header.encapsulation, END);
    put_counter(std::span(bytes).subspan<KEM_HEADER_BYTES, 4>( ), header.epoch);
    put_counter(std::span(bytes).subspan<KEM_HEADER_BYTES + 4, 4>( ),
                header.previous);
    put_counter(std::span(bytes).last<4>( ), header.number);
    return bytes;
}

[[nodiscard]] inline Header decode_header(
    std::span<const unsigned char, HEADER_BYTES> bytes) {
    Header header{
        .public_key    = { },
        .encapsulation = { },
        .epoch         = get_counter(bytes.subspan<KEM_HEADER_BYTES, 4>( )),
        .previous      = get_counter(bytes.subspan<KEM_HEADER_BYTES + 4, 4>( )),
        .number        = get_counter(bytes.last<4>( ))};
    std::ranges::copy(bytes.first<KemPublicKey{ }.size( )>( ),
                      header.public_key.begin( ));
    std::ranges::copy(
        bytes.subspan<KemPublicKey{ }.size( ), KemCiphertext{ }.size( )>( ),
        header.encapsulation.begin( ));
    return header;
}

/* the bootstrap root and the responder public key come from the invitation. */
class Session {
public:
    Session(Key bootstrap, const KemPublicKey& verified_responder,
            Context context)
        : context(context) {
        auto outbound = encapsulate(verified_responder);
        if (!outbound) {
            throw std::invalid_argument("invalid responder ratchet key");
        }
        start_sending(state, bootstrap, *outbound, 1);
    }

    Session(Key bootstrap, KemSeed local_responder, Context context)
        : context(context) {
        state.root = std::move(bootstrap);
        state.own  = std::move(local_responder);
    }

    [[nodiscard]] bool can_send( ) const { return state.send.has_value( ); }

    [[nodiscard]] std::vector<unsigned char> encrypt(Bytes plaintext) {
        if (!state.send || state.header.number == LAST_COUNTER) {
            throw std::logic_error("ratchet sending chain unavailable");
        }
        const auto ENCODED = encode_header(state.header);
        auto       next    = advance_chain(*state.send);
        const auto SEALED =
            seal(next.message_key, plaintext, associated(ENCODED));
        std::vector<unsigned char> frame(ENCODED.begin( ), ENCODED.end( ));
        frame.insert(frame.end( ), SEALED.begin( ), SEALED.end( ));
        state.send = std::move(next.chain_key);
        ++state.header.number;
        return frame;
    }

    [[nodiscard]] std::optional<std::vector<unsigned char>> decrypt(
        Bytes frame) {
        if (frame.size( ) < HEADER_BYTES + NONCE_BYTES + TAG_BYTES ||
            frame.size( ) >
                HEADER_BYTES + NONCE_BYTES + TAG_BYTES + MAX_PLAINTEXT_BYTES) {
            return std::nullopt;
        }
        const auto ENCODED = frame.first<HEADER_BYTES>( );
        const auto HEADER  = decode_header(ENCODED);
        if (HEADER.epoch == 0 || HEADER.epoch >= LAST_COUNTER - 1 ||
            HEADER.number == LAST_COUNTER) {
            return std::nullopt;
        }
        const auto AD     = associated(ENCODED);
        const auto SEALED = frame.subspan<HEADER_BYTES>( );
        if (HEADER.epoch < state.inbound_epoch ||
            (HEADER.epoch == state.inbound_epoch &&
             HEADER.number < state.received)) {
            const auto SAVED =
                std::ranges::find_if(skipped, [&](const auto& entry) {
                    return entry.epoch == HEADER.epoch &&
                           entry.number == HEADER.number;
                });
            if (SAVED == skipped.end( )) {
                return std::nullopt;
            }
            auto plaintext = open(SAVED->key, SEALED, AD);
            if (plaintext) {
                skipped.erase(SAVED);
            }
            return plaintext;
        }
        const bool TURN = HEADER.epoch != state.inbound_epoch;
        if (TURN && HEADER.epoch != state.header.epoch + 1) {
            return std::nullopt;
        }

        auto               candidate = state.copy( );
        std::list<Skipped> staged;
        if (TURN) {
            if (!skip_to(candidate, staged, HEADER.previous)) {
                return std::nullopt;
            }
            auto incoming =
                advance_root(candidate.root,
                             decapsulate(candidate.own, HEADER.encapsulation));
            candidate.root          = std::move(incoming.root_key);
            candidate.receive       = std::move(incoming.chain_key);
            candidate.inbound_epoch = HEADER.epoch;
            candidate.received      = 0;
        }
        if (!candidate.receive || !skip_to(candidate, staged, HEADER.number)) {
            return std::nullopt;
        }
        auto next      = advance_chain(*candidate.receive);
        auto plaintext = open(next.message_key, SEALED, AD);
        if (!plaintext) {
            return std::nullopt;
        }
        if (TURN) {
            const auto OUTBOUND = encapsulate(HEADER.public_key);
            if (!OUTBOUND) {
                return std::nullopt;
            }
            auto root = std::move(candidate.root);
            start_sending(candidate, root, *OUTBOUND, HEADER.epoch + 1);
        }
        candidate.receive = std::move(next.chain_key);
        ++candidate.received;
        state = std::move(candidate);
        skipped.splice(skipped.end( ), staged);
        return plaintext;
    }

private:
    struct State {
        Key                root;
        KemSeed            own;
        Header             header{ };
        std::optional<Key> send;
        std::optional<Key> receive;
        std::uint32_t      inbound_epoch = 0;
        std::uint32_t      received      = 0;

        [[nodiscard]] State copy( ) const {
            return {
                .root   = copy_key(root),
                .own    = copy_key(own),
                .header = header,
                .send   = send ? std::optional{copy_key(*send)} : std::nullopt,
                .receive =
                    receive ? std::optional{copy_key(*receive)} : std::nullopt,
                .inbound_epoch = inbound_epoch,
                .received      = received};
        }
    };

    struct Skipped {
        std::uint32_t epoch;
        std::uint32_t number;
        Key           key;
    };

    [[nodiscard]] std::array<unsigned char, KEY_BYTES + HEADER_BYTES>
    associated(std::span<const unsigned char, HEADER_BYTES> header) const {
        std::array<unsigned char, KEY_BYTES + HEADER_BYTES> bytes{ };
        auto* const END = std::ranges::copy(context, bytes.begin( )).out;
        std::ranges::copy(header, END);
        return bytes;
    }

    [[nodiscard]] bool skip_to(State& candidate, std::list<Skipped>& staged,
                               std::uint32_t until) const {
        if (until == candidate.received) {
            return true;
        }
        if (!candidate.receive || until < candidate.received ||
            until - candidate.received >
                MAX_SKIPPED - skipped.size( ) - staged.size( )) {
            return false;
        }
        while (candidate.received < until) {
            auto next = advance_chain(*candidate.receive);
            staged.push_back({.epoch  = candidate.inbound_epoch,
                              .number = candidate.received,
                              .key    = std::move(next.message_key)});
            candidate.receive = std::move(next.chain_key);
            ++candidate.received;
        }
        return true;
    }

    static void start_sending(State& candidate, const Key& root,
                              const Encapsulation& outgoing,
                              std::uint32_t        epoch) {
        auto own         = generate_kem( );
        auto next        = advance_root(root, outgoing.shared);
        candidate.root   = std::move(next.root_key);
        candidate.own    = std::move(own.private_key);
        candidate.send   = std::move(next.chain_key);
        candidate.header = {.public_key    = own.public_key,
                            .encapsulation = outgoing.ciphertext,
                            .epoch         = epoch,
                            .previous      = candidate.header.number,
                            .number        = 0};
    }

    Context            context;
    State              state;
    std::list<Skipped> skipped;
};

}  // namespace patchbay::chat::ratchet

#endif
