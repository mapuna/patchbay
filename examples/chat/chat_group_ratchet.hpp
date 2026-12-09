/*
 * seal room broadcasts once per sender. verify the sender signature before
 * advancing the receiving chain and retain only bounded skipped keys.
 * an authenticated room invitation establishes the starting key material.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_GROUP_RATCHET_HPP
#define PATCHBAY_EXAMPLE_CHAT_GROUP_RATCHET_HPP

#include "chat_ratchet.hpp"

namespace patchbay::chat::ratchet {

inline constexpr std::size_t COUNTER_BYTES = 4;
inline constexpr std::size_t GROUP_OVERHEAD =
    COUNTER_BYTES + NONCE_BYTES + TAG_BYTES + SIGNATURE_BYTES;

[[nodiscard]] inline std::vector<unsigned char> group_associated(
    const Context& room, Bytes body) {
    std::vector<unsigned char> bytes(room.begin( ), room.end( ));
    bytes.insert(bytes.end( ), body.begin( ), body.end( ));
    return bytes;
}

class GroupSender {
public:
    GroupSender(Key initial_chain, SigningKey signing, Context room)
        : chain(std::move(initial_chain)),
          signing(signing_key(signing)),
          room(room) {}

    [[nodiscard]] std::vector<unsigned char> encrypt(Bytes plaintext) {
        if (index == LAST_COUNTER) {
            throw std::logic_error("room sender key exhausted");
        }
        std::array<unsigned char, COUNTER_BYTES> counter{ };
        put_counter(counter, index);
        auto       next = advance_chain(chain);
        const auto SEALED =
            seal(next.message_key, plaintext, group_associated(room, counter));
        std::vector<unsigned char> frame(counter.begin( ), counter.end( ));
        frame.insert(frame.end( ), SEALED.begin( ), SEALED.end( ));
        const auto SIGNATURE = sign(signing, group_associated(room, frame));
        frame.insert(frame.end( ), SIGNATURE.begin( ), SIGNATURE.end( ));
        chain = std::move(next.chain_key);
        ++index;
        return frame;
    }

private:
    Key           chain;
    ProviderKey   signing;
    Context       room;
    std::uint32_t index = 0;
};

class GroupReceiver {
public:
    GroupReceiver(Key initial_chain, VerifyKey signing, Context room)
        : chain(std::move(initial_chain)),
          signing(verifying_key(signing)),
          room(room) {}

    [[nodiscard]] std::optional<std::vector<unsigned char>> decrypt(
        Bytes frame) {
        if (frame.size( ) < GROUP_OVERHEAD ||
            frame.size( ) > GROUP_OVERHEAD + MAX_PLAINTEXT_BYTES) {
            return std::nullopt;
        }
        const auto COUNTER      = frame.first<COUNTER_BYTES>( );
        const auto NUMBER       = get_counter(COUNTER);
        const auto BODY         = frame.first(frame.size( ) - SIGNATURE_BYTES);
        const auto SIGNED_BYTES = group_associated(room, BODY);
        if (NUMBER == LAST_COUNTER ||
            !verify(signing, frame.last<SIGNATURE_BYTES>( ), SIGNED_BYTES)) {
            return std::nullopt;
        }

        const auto SEALED = BODY.subspan<COUNTER_BYTES>( );
        const auto AD     = group_associated(room, COUNTER);
        if (NUMBER < index) {
            const auto FOUND = std::ranges::find_if(
                skipped,
                [NUMBER](const auto& entry) { return entry.number == NUMBER; });
            if (FOUND == skipped.end( )) {
                return std::nullopt;
            }
            auto plaintext = open(FOUND->key, SEALED, AD);
            if (plaintext) {
                skipped.erase(FOUND);
            }
            return plaintext;
        }
        if (NUMBER - index > MAX_SKIPPED - skipped.size( )) {
            return std::nullopt;
        }

        auto               candidate = copy_key(chain);
        std::list<Skipped> staged;
        for (auto current = index; current < NUMBER; ++current) {
            auto next = advance_chain(candidate);
            staged.push_back(
                {.number = current, .key = std::move(next.message_key)});
            candidate = std::move(next.chain_key);
        }
        auto next      = advance_chain(candidate);
        auto plaintext = open(next.message_key, SEALED, AD);
        if (plaintext) {
            chain = std::move(next.chain_key);
            index = NUMBER + 1;
            skipped.splice(skipped.end( ), staged);
        }
        return plaintext;
    }

private:
    struct Skipped {
        std::uint32_t number;
        Key           key;
    };

    Key                chain;
    ProviderKey        signing;
    Context            room;
    std::uint32_t      index = 0;
    std::list<Skipped> skipped;
};

}  // namespace patchbay::chat::ratchet

#endif
