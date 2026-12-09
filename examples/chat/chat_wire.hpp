/*
 * frame the chat example's text commands and replies as bounded lines.
 * keep field separators out of payloads and carry each admission ticket
 * field to the worker that reserved its slot. the protocol belongs to the
 * example host and does not change the patchbay peer wire format.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_WIRE_HPP
#define PATCHBAY_EXAMPLE_CHAT_WIRE_HPP

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <optional>
#include <patchbay/client_admission.hpp>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace patchbay::chat {

inline constexpr std::size_t PRIVATE_SLOT_BYTES     = 4096;
inline constexpr std::size_t PRIVATE_SLOT_HEX_BYTES = 2 * PRIVATE_SLOT_BYTES;
inline constexpr std::size_t MAX_MESSAGE_BYTES      = 1000;
inline constexpr std::size_t MAX_FIELDS             = 10;
inline constexpr std::size_t MAX_NAME_BYTES         = 64;
inline constexpr std::size_t MAX_FRAME_BYTES =
    PRIVATE_SLOT_HEX_BYTES + MAX_NAME_BYTES + 16;
inline constexpr std::size_t TICKET_FIELD_COUNT = 6;

using Frame = std::vector<std::string>;

[[nodiscard]] inline bool visible_field(std::string_view field) {
    constexpr unsigned char DELETE_CONTROL = 0x7f;
    constexpr unsigned char C1_PREFIX      = 0xc2;
    constexpr unsigned char C1_FIRST       = 0x80;
    constexpr unsigned char C1_LAST        = 0x9f;
    return std::ranges::none_of(field,
                                [](unsigned char byte) {
                                    return byte < ' ' || byte == DELETE_CONTROL;
                                }) &&
           std::adjacent_find(field.begin( ), field.end( ),
                              [](unsigned char first, unsigned char second) {
                                  return first == C1_PREFIX &&
                                         second >= C1_FIRST &&
                                         second <= C1_LAST;
                              }) == field.end( );
}

[[nodiscard]] inline bool name_is_valid(std::string_view name) {
    return !name.empty( ) && name.size( ) <= MAX_NAME_BYTES &&
           std::ranges::all_of(name, [](unsigned char byte) {
               return (byte >= 'a' && byte <= 'z') ||
                      (byte >= 'A' && byte <= 'Z') ||
                      (byte >= '0' && byte <= '9') || byte == '_' ||
                      byte == '-' || byte == '.';
           });
}

[[nodiscard]] inline bool message_is_valid(std::string_view message) {
    return !message.empty( ) && message.size( ) <= MAX_MESSAGE_BYTES &&
           visible_field(message);
}

[[nodiscard]] inline bool private_slot_is_valid(std::string_view slot) {
    return slot.size( ) == PRIVATE_SLOT_HEX_BYTES &&
           std::ranges::all_of(slot, [](unsigned char byte) {
               return (byte >= '0' && byte <= '9') ||
                      (byte >= 'a' && byte <= 'f');
           });
}

/* the socket reader removes the newline before passing a frame here. */
[[nodiscard]] inline std::optional<Frame> decode_frame(std::string_view line) {
    if (line.empty( ) || line.size( ) >= MAX_FRAME_BYTES) {
        return std::nullopt;
    }

    Frame frame;
    while (frame.size( ) < MAX_FIELDS) {
        const auto SEPARATOR = line.find('\t');
        const auto FIELD     = line.substr(0, SEPARATOR);
        if (!visible_field(FIELD) || (frame.empty( ) && FIELD.empty( ))) {
            return std::nullopt;
        }
        frame.emplace_back(FIELD);
        if (SEPARATOR == std::string_view::npos) {
            return frame;
        }
        line.remove_prefix(SEPARATOR + 1);
    }
    return std::nullopt;
}

/* reject fields that could change the shape or size of the frame. */
[[nodiscard]] inline std::string encode_frame(
    std::initializer_list<std::string_view> fields) {
    if (fields.size( ) == 0 || fields.size( ) > MAX_FIELDS ||
        fields.begin( )->empty( )) {
        throw std::invalid_argument("invalid chat frame");
    }
    std::string line;
    for (const auto& field : fields) {
        if (!visible_field(field) ||
            field.size( ) >= MAX_FRAME_BYTES - line.size( )) {
            throw std::invalid_argument("invalid chat field");
        }
        line.append(field);
        line.push_back('\t');
    }
    line.back( ) = '\n';
    return line;
}

[[nodiscard]] inline std::optional<std::uint64_t> parse_unsigned(
    std::string_view field) {
    if (field.empty( )) {
        return std::nullopt;
    }
    std::uint64_t     number = 0;
    const auto* const END    = std::to_address(field.end( ));
    const auto        RESULT = std::from_chars(field.data( ), END, number);
    if (RESULT.ec != std::errc{ } || RESULT.ptr != END) {
        return std::nullopt;
    }
    return number;
}

/* the first two fields name the reply and the viewer endpoint. */
[[nodiscard]] inline std::string offer_ticket(
    std::string_view endpoint, const SessionAdmissionTicket& ticket) {
    const auto GENERATION = std::to_string(ticket.connection.generation.value);
    return encode_frame({"TICKET", endpoint, ticket.cluster_id,
                         ticket.connection.session_id.value, GENERATION,
                         ticket.serving_node_id.value,
                         ticket.serving_incarnation.value,
                         ticket.reservation_id});
}

[[nodiscard]] inline std::string present_ticket(
    const SessionAdmissionTicket& ticket) {
    const auto GENERATION = std::to_string(ticket.connection.generation.value);
    return encode_frame(
        {"BIND", ticket.cluster_id, ticket.connection.session_id.value,
         GENERATION, ticket.serving_node_id.value,
         ticket.serving_incarnation.value, ticket.reservation_id});
}

/* read the six fields after the command and any routing prefix. */
[[nodiscard]] inline std::optional<SessionAdmissionTicket> parse_ticket(
    std::span<const std::string> fields) {
    enum TicketField : std::uint8_t {
        CLUSTER,
        SESSION,
        GENERATION_FIELD,
        DESTINATION,
        INCARNATION,
        RESERVATION
    };
    if (fields.size( ) != TICKET_FIELD_COUNT ||
        std::ranges::any_of(fields, &std::string::empty)) {
        return std::nullopt;
    }
    const auto GENERATION = parse_unsigned(fields[GENERATION_FIELD]);
    if (!GENERATION) {
        return std::nullopt;
    }
    return SessionAdmissionTicket{
        .connection          = {.session_id = {.value = fields[SESSION]},
                                .generation = {.value = *GENERATION}},
        .serving_node_id     = {.value = fields[DESTINATION]},
        .serving_incarnation = {.value = fields[INCARNATION]},
        .reservation_id      = fields[RESERVATION],
        .cluster_id          = fields[CLUSTER],
    };
}

}  // namespace patchbay::chat

#endif
