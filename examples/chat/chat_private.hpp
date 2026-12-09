/*
 * publish one opaque slot at each chat interval. select a local room or
 * direct conversation without changing the receiving subscriptions, and
 * display text only after the outer slot and inner ratchet authenticate.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_PRIVATE_HPP
#define PATCHBAY_EXAMPLE_CHAT_PRIVATE_HPP

#include <deque>
#include <iostream>
#include <mutex>
#include <syncstream>

#include "chat_private_invite.hpp"

namespace patchbay::chat::private_chat {

inline constexpr std::size_t SLOT_BYTES = PRIVATE_SLOT_BYTES;
inline constexpr std::size_t SLOT_CONTENT =
    SLOT_BYTES - NONCE_BYTES - TAG_BYTES;
inline constexpr std::size_t LENGTH_BYTES = 2;
inline constexpr std::size_t PRIVATE_TEXT_BYTES =
    SLOT_CONTENT - LENGTH_BYTES - GROUP_OVERHEAD;
inline constexpr std::size_t MAX_PENDING      = 32;
inline constexpr auto        SLOT_INTERVAL    = std::chrono::milliseconds(250);
inline constexpr std::string_view SLOT_DOMAIN = "patchbay-chat/slot-v2/";
static_assert(HEADER_BYTES + NONCE_BYTES + TAG_BYTES + 1 <= GROUP_OVERHEAD);

using Slot        = std::array<unsigned char, SLOT_BYTES>;
using SlotContent = Secret<SLOT_CONTENT>;

[[nodiscard]] inline Bytes bytes(std::string_view text) {
    // character types can view the object representation without copying.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    return {reinterpret_cast<const unsigned char*>(text.data( )), text.size( )};
}

[[nodiscard]] inline std::string wrap(const Key& outer, Bytes message,
                                      std::string_view source) {
    SlotContent content;
    if (message.empty( ) || message.size( ) > SLOT_CONTENT - LENGTH_BYTES) {
        throw std::invalid_argument("invalid private slot length");
    }
    randombytes_buf(content.view( ).data( ), content.view( ).size( ));
    auto length     = content.view( ).first<LENGTH_BYTES>( );
    length.front( ) = static_cast<unsigned char>(message.size( ) >> 8U);
    length.back( )  = static_cast<unsigned char>(message.size( ));
    std::ranges::copy(message,
                      content.view( ).subspan<LENGTH_BYTES>( ).begin( ));
    const auto AD = std::string(SLOT_DOMAIN) + std::string(source);
    return hex(seal(outer, content.view( ), bytes(AD)));
}

[[nodiscard]] inline std::optional<std::vector<unsigned char>> unwrap(
    const Key& outer, Slot const& slot, Bytes ad) {
    auto content = open(outer, slot, ad);
    if (!content || content->size( ) != SLOT_CONTENT) {
        return std::nullopt;
    }
    const auto LENGTH = std::span(*content).first<LENGTH_BYTES>( );
    const auto SIZE   = (static_cast<unsigned int>(LENGTH.front( )) << 8U) |
                      static_cast<unsigned int>(LENGTH.back( ));
    if (SIZE == 0 || SIZE > SLOT_CONTENT - LENGTH_BYTES) {
        return std::nullopt;
    }
    const auto MESSAGE = std::span(*content).subspan(LENGTH_BYTES, SIZE);
    return std::vector<unsigned char>(MESSAGE.begin( ), MESSAGE.end( ));
}

class Chat {
public:
    explicit Chat(Invite invite)
        : invite(std::move(invite)), peers(this->invite.contacts.size( )) {
        if (!this->invite.rooms.empty( )) {
            selection = {.room = true, .index = 0};
        }
    }

    [[nodiscard]] const std::vector<std::string>& sources( ) const {
        return invite.sources;
    }
    [[nodiscard]] const std::string& source( ) const {
        return invite.sources.at(invite.self);
    }

    void input(std::string_view line) {
        std::osyncstream       output(std::cout);
        const std::scoped_lock LOCK(mutex);
        if (line == "/rooms") {
            for (const auto& room : invite.rooms) {
                output << "Room " << room.number << '\n' << std::flush;
            }
            return;
        }
        if (line.starts_with("/room ") || line.starts_with("/dm ")) {
            select(line, output);
        } else if (line.starts_with('/') || !selection) {
            output << "/rooms  /room NUMBER  /dm DEVICE  /quit\n" << std::flush;
        } else if (pending.size( ) >= MAX_PENDING ||
                   line.size( ) > PRIVATE_TEXT_BYTES ||
                   !message_is_valid(line)) {
            output << "Private message rejected by queue or text limits.\n"
                   << std::flush;
        } else {
            pending.push_back(
                {.destination = *selection, .text = std::string(line)});
            output << "Queued.\n" << std::flush;
        }
    }

    [[nodiscard]] std::string slot( ) {
        const std::scoped_lock LOCK(mutex);
        if (prefer_control) {
            prefer_control = false;
            if (auto control = next_control( )) {
                return std::move(*control);
            }
        } else {
            prefer_control = true;
        }
        const auto READY =
            std::ranges::find_if(pending, [this](const Pending& item) {
                return item.destination.room ||
                       peers.at(item.destination.index).ready;
            });
        if (READY != pending.end( )) {
            auto message = send(*READY);
            pending.erase(READY);
            return message;
        }
        if (auto control = next_control( )) {
            return std::move(*control);
        }
        return hex(random_public<Slot>( ));
    }

    void receive(const Frame& frame) {
        constexpr std::size_t MESSAGE_FIELDS = 3;
        if (frame.size( ) != MESSAGE_FIELDS || frame.front( ) != "MESSAGE" ||
            frame.at(2).size( ) != PRIVATE_SLOT_HEX_BYTES) {
            return;
        }
        const auto SOURCE = std::ranges::find(sources( ), frame.at(1));
        if (SOURCE == sources( ).end( ) || *SOURCE == source( )) {
            return;
        }
        Slot slot{ };
        if (sodium_hex2bin(slot.data( ), slot.size( ), frame.at(2).data( ),
                           frame.at(2).size( ), nullptr, nullptr,
                           nullptr) != 0) {
            return;
        }
        const auto MEMBER =
            static_cast<unsigned int>(SOURCE - sources( ).begin( ));
        const auto             AD = std::string(SLOT_DOMAIN) + *SOURCE;
        std::osyncstream       output(std::cout);
        const std::scoped_lock LOCK(mutex);
        for (std::size_t index = 0; index < invite.contacts.size( ); ++index) {
            auto& contact = invite.contacts.at(index);
            if (contact.member == MEMBER) {
                if (const auto INNER = unwrap(contact.outer, slot, bytes(AD))) {
                    receive_direct(index, *INNER, output);
                    return;
                }
            }
        }
        for (auto& room : invite.rooms) {
            const auto SENDER =
                std::ranges::find(room.members, MEMBER, &RoomMember::member);
            if (SENDER == room.members.end( )) {
                continue;
            }
            if (const auto INNER = unwrap(room.outer, slot, bytes(AD))) {
                if (const auto TEXT = SENDER->receiver.decrypt(*INNER)) {
                    display(output, "Room " + std::to_string(room.number),
                            MEMBER, *TEXT);
                }
                return;
            }
        }
    }

private:
    enum class DirectKind : unsigned char { HELLO = 1, ACK, MESSAGE };

    struct Link {
        std::vector<unsigned char> hello;
        std::vector<unsigned char> accepted_hello;
        std::vector<unsigned char> acknowledgment;
        bool                       ready       = false;
        bool                       ack_pending = false;
    };

    struct Destination {
        bool        room;
        std::size_t index;
    };

    struct Pending {
        Destination destination;
        std::string text;
    };

    void select(std::string_view line, std::ostream& output) {
        selection.reset( );
        const bool ROOM   = line.starts_with("/room ");
        const auto NUMBER = parse_unsigned(line.substr(ROOM ? 6 : 4));
        if (NUMBER && *NUMBER > 0 &&
            *NUMBER <= (ROOM ? MAX_ROOMS : MAX_MEMBERS)) {
            if (ROOM) {
                const auto FOUND =
                    std::ranges::find(invite.rooms, *NUMBER, &Room::number);
                if (FOUND != invite.rooms.end( )) {
                    selection = {.room  = true,
                                 .index = static_cast<std::size_t>(
                                     FOUND - invite.rooms.begin( ))};
                    output << "Selected room " << *NUMBER << '\n' << std::flush;
                    return;
                }
            } else {
                const auto FOUND = std::ranges::find(
                    invite.contacts, *NUMBER - 1, &Contact::member);
                if (FOUND != invite.contacts.end( )) {
                    selection = {.room  = false,
                                 .index = static_cast<std::size_t>(
                                     FOUND - invite.contacts.begin( ))};
                    output << "Selected device " << *NUMBER << '\n'
                           << std::flush;
                    return;
                }
            }
        }
        output << "Unknown private destination.\n" << std::flush;
    }

    [[nodiscard]] std::string send(const Pending& item) {
        if (item.destination.room) {
            auto& room = invite.rooms.at(item.destination.index);
            return wrap(room.outer, room.sender.encrypt(bytes(item.text)),
                        source( ));
        }
        auto& contact = invite.contacts.at(item.destination.index);
        std::vector<unsigned char> message{
            static_cast<unsigned char>(DirectKind::MESSAGE)};
        const auto TEXT = bytes(item.text);
        message.insert(message.end( ), TEXT.begin( ), TEXT.end( ));
        return wrap(contact.outer, contact.session.encrypt(message), source( ));
    }

    [[nodiscard]] std::optional<std::string> next_control( ) {
        for (std::size_t attempt = 0; attempt < peers.size( ); ++attempt) {
            const auto INDEX = control_index;
            control_index    = (control_index + 1) % peers.size( );
            auto& link       = peers.at(INDEX);
            auto& contact    = invite.contacts.at(INDEX);
            if (!contact.session.can_send( ) ||
                (link.ready && !link.ack_pending)) {
                continue;
            }
            const bool ACK   = link.ack_pending;
            auto&      frame = ACK ? link.acknowledgment : link.hello;
            // retry the encrypted control frame without consuming another key.
            if (frame.empty( )) {
                const std::array CONTROL{static_cast<unsigned char>(
                    ACK ? DirectKind::ACK : DirectKind::HELLO)};
                frame = contact.session.encrypt(CONTROL);
            }
            link.ack_pending = false;
            return wrap(contact.outer, frame, source( ));
        }
        return std::nullopt;
    }

    void receive_direct(std::size_t index, Bytes inner, std::ostream& output) {
        auto& contact = invite.contacts.at(index);
        auto& link    = peers.at(index);
        if (std::ranges::equal(inner, link.accepted_hello)) {
            link.ack_pending = true;
            return;
        }
        const auto MESSAGE = contact.session.decrypt(inner);
        if (!MESSAGE || MESSAGE->empty( )) {
            return;
        }
        switch (static_cast<DirectKind>(MESSAGE->front( ))) {
            case DirectKind::HELLO:
                if (MESSAGE->size( ) == 1) {
                    link.accepted_hello.assign(inner.begin( ), inner.end( ));
                    link.ack_pending = true;
                    link.ready       = true;
                }
                break;
            case DirectKind::ACK:
                link.ready = MESSAGE->size( ) == 1 || link.ready;
                break;
            case DirectKind::MESSAGE:
                link.ready = true;
                display(output, "Direct", contact.member,
                        std::span(*MESSAGE).subspan(1));
                break;
        }
    }

    static void display(std::ostream& output, std::string_view label,
                        unsigned int member, Bytes plaintext) {
        if (plaintext.empty( )) {
            return;
        }
        const std::string_view TEXT(
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
            reinterpret_cast<const char*>(plaintext.data( )),
            plaintext.size( ));
        if (TEXT.size( ) <= PRIVATE_TEXT_BYTES && message_is_valid(TEXT)) {
            output << label << " from device " << member + 1 << ": " << TEXT
                   << '\n'
                   << std::flush;
        }
    }

    Invite                     invite;
    std::vector<Link>          peers;
    std::optional<Destination> selection;
    std::deque<Pending>        pending;
    std::mutex                 mutex;
    std::size_t                control_index  = 0;
    bool                       prefer_control = true;
};

}  // namespace patchbay::chat::private_chat

#endif
