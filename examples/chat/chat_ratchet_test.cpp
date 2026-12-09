/*
 * exercise the pairwise and room ratchets through key changes, reordered
 * delivery, replay, and authentication failures. check that rejecting a
 * bad frame does not consume the receiving key or advance the chain.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <iostream>

#include "chat_private.hpp"

namespace {

using patchbay::chat::private_slot_is_valid;
using namespace patchbay::chat::private_chat;

void require(bool condition, std::string_view reason) {
    if (!condition) {
        throw std::runtime_error(std::string(reason));
    }
}

void pairwise( ) {
    auto       seed    = random_key( );
    auto       initial = generate_kem( );
    const auto CONTEXT = random_public<Context>( );
    Session    alice(copy_key(seed), initial.public_key, CONTEXT);
    Session    bob(std::move(seed), std::move(initial.private_key), CONTEXT);
    const std::vector<unsigned char> TEXT{1, 2, 3};
    require(!bob.can_send( ), "responder sent without a valid first message");
    const auto FIRST   = alice.encrypt(TEXT);
    const auto SECOND  = alice.encrypt(TEXT);
    auto       altered = SECOND;
    altered.at(KemPublicKey{ }.size( )) ^= 1U;
    require(!bob.decrypt(altered) && !bob.can_send( ),
            "forged first message advanced state");
    require(bob.decrypt(SECOND) == TEXT,
            "could not open reordered first chain");
    const auto REPLY = bob.encrypt(TEXT);
    require(alice.decrypt(REPLY) == TEXT,
            "could not receive and rotate the first encapsulation");
    const auto LATER = alice.encrypt(TEXT);
    require(bob.decrypt(LATER) == TEXT, "rotated peer could not decrypt");
    altered = FIRST;
    altered.back( ) ^= 1U;
    require(!bob.decrypt(altered), "altered skipped frame was accepted");
    require(bob.decrypt(FIRST) == TEXT,
            "old skipped key disappeared at rotation");
    require(!bob.decrypt(FIRST) && !bob.decrypt(SECOND),
            "pairwise replay was accepted");

    const auto NEXT      = alice.encrypt(TEXT);
    auto       excessive = NEXT;
    auto       header    = std::span(excessive).first<HEADER_BYTES>( );
    put_counter(header.last<4>( ), static_cast<std::uint32_t>(MAX_SKIPPED + 2));
    require(!bob.decrypt(excessive) && bob.decrypt(NEXT) == TEXT,
            "invalid counter damaged authenticated receive state");
}

void late_peer( ) {
    auto              root      = random_key( );
    auto              outer     = random_key( );
    auto              responder = generate_kem( );
    const auto        CONTEXT   = random_public<Context>( );
    const std::string SOURCE    = hex(random_public<Source>( ));
    Invite            invite{.sources = {SOURCE, hex(random_public<Source>( ))},
                             .contacts = { },
                             .rooms    = {}};
    invite.contacts.push_back(
        {.member  = 1,
         .outer   = copy_key(outer),
         .session = Session(copy_key(root), responder.public_key, CONTEXT)});
    Chat       alice(std::move(invite));
    Session    bob(std::move(root), std::move(responder.private_key), CONTEXT);
    const auto FIRST = alice.slot( );
    for (std::size_t index = 0; index < MAX_SKIPPED; ++index) {
        require(private_slot_is_valid(alice.slot( )),
                "retry changed slot size");
    }
    const auto LAST = alice.slot( );
    Slot       slot{ };
    require(FIRST != LAST && private_slot_is_valid(LAST) &&
                sodium_hex2bin(slot.data( ), slot.size( ), LAST.data( ),
                               LAST.size( ), nullptr, nullptr, nullptr) == 0,
            "retried control reused its outer ciphertext");
    const auto HELLO =
        unwrap(outer, slot, bytes(std::string(SLOT_DOMAIN) + SOURCE));
    require(HELLO && bob.decrypt(*HELLO).has_value( ),
            "control retries exhausted the late peer's skipped-key budget");
}

void group( ) {
    auto          chain   = random_key( );
    auto          signing = generate_signing_pair( );
    const auto    ROOM    = random_public<Context>( );
    GroupReceiver bob(copy_key(chain), signing.public_key, ROOM);
    GroupReceiver carol(copy_key(chain), signing.public_key, ROOM);
    GroupReceiver outsider(random_key( ), signing.public_key, ROOM);
    auto          impostor_keys = generate_signing_pair( );
    GroupSender impostor(copy_key(chain), std::move(impostor_keys.private_key),
                         ROOM);
    GroupSender alice(std::move(chain), std::move(signing.private_key), ROOM);
    const std::vector<unsigned char> TEXT{3, 2, 1};
    const auto                       FIRST  = alice.encrypt(TEXT);
    const auto                       SECOND = alice.encrypt(TEXT);
    require(!bob.decrypt(impostor.encrypt(TEXT)),
            "a holder of the chain key forged another sender");
    require(bob.decrypt(SECOND) == TEXT && carol.decrypt(SECOND) == TEXT,
            "the same ciphertext did not reach both members");
    require(bob.decrypt(FIRST) == TEXT && !bob.decrypt(FIRST),
            "invalid group skipped-key behavior");
    require(!outsider.decrypt(FIRST),
            "a client without the room key read a room message");

    auto          rekeyed       = random_key( );
    auto          fresh_signing = generate_signing_pair( );
    const auto    NEXT_ROOM     = random_public<Context>( );
    GroupReceiver bob_new(copy_key(rekeyed), fresh_signing.public_key,
                          NEXT_ROOM);
    GroupSender   alice_new(std::move(rekeyed),
                            std::move(fresh_signing.private_key), NEXT_ROOM);
    const auto    AFTER_REMOVAL = alice_new.encrypt(TEXT);
    require(
        bob_new.decrypt(AFTER_REMOVAL) == TEXT && !carol.decrypt(AFTER_REMOVAL),
        "room rotation failed to exclude the previous member");
}

}  // namespace

int main( ) {
    try {
        pairwise( );
        group( );
        late_peer( );
    } catch (const std::exception& error) {
        std::cerr << error.what( ) << '\n';
        return 1;
    }
}
