/*
 * define the private gateway's fixed-size cells and setup. bind the order
 * of each device's receive cells to the provisioned aliases and keep the
 * original chat framing on the gateway's internal connections.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_PRIVACY_PROTOCOL_HPP
#define PATCHBAY_EXAMPLE_CHAT_PRIVACY_PROTOCOL_HPP

#include <sodium.h>

#include <array>
#include <chrono>

#include "chat_wire.hpp"

namespace patchbay::chat::privacy {

inline constexpr std::size_t ALIAS_BYTES = 32;
inline constexpr std::size_t MIN_DEVICES = 2;
inline constexpr std::size_t MAX_DEVICES = 16;
inline constexpr auto        TICK        = std::chrono::milliseconds(250);
inline constexpr std::array<unsigned char, 1> READY{1};
using Cell        = std::array<unsigned char, PRIVATE_SLOT_BYTES>;
using CohortProof = std::array<unsigned char, crypto_hash_sha256_BYTES>;

[[nodiscard]] inline bool alias_is_valid(std::string_view alias) {
    return alias.size( ) == ALIAS_BYTES &&
           std::ranges::all_of(alias, [](unsigned char byte) {
               return (byte >= '0' && byte <= '9') ||
                      (byte >= 'a' && byte <= 'f');
           });
}

[[nodiscard]] inline CohortProof prove_cohort(
    std::string_view self, const std::vector<std::string>& sources) {
    // aliases all have the same length, so their boundaries are implicit.
    std::vector<unsigned char> bytes(self.begin( ), self.end( ));
    for (const auto& source : sources) {
        bytes.insert(bytes.end( ), source.begin( ), source.end( ));
    }
    CohortProof proof{ };
    if (crypto_hash_sha256(proof.data( ), bytes.data( ), bytes.size( )) != 0) {
        throw std::runtime_error("could not check private delivery group");
    }
    return proof;
}

[[nodiscard]] inline std::optional<Cell> decode_cell(std::string_view text) {
    Cell cell{ };
    if (text.size( ) != PRIVATE_SLOT_HEX_BYTES ||
        sodium_hex2bin(cell.data( ), cell.size( ), text.data( ), text.size( ),
                       nullptr, nullptr, nullptr) != 0) {
        return std::nullopt;
    }
    return cell;
}

[[nodiscard]] inline std::string encode_cell(
    std::span<const unsigned char> cell) {
    std::string text(PRIVATE_SLOT_HEX_BYTES + 1, '\0');
    sodium_bin2hex(text.data( ), text.size( ), cell.data( ), cell.size( ));
    text.pop_back( );
    return text;
}

}  // namespace patchbay::chat::privacy

#endif
