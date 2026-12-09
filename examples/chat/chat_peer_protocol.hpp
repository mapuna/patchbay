/*
 * define one-use peer attachment grants and their validity windows. the
 * first hop receives only a route ordinal, and the serving peer opens the
 * grant inside the authenticated tls stream.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_PEER_PROTOCOL_HPP
#define PATCHBAY_EXAMPLE_CHAT_PEER_PROTOCOL_HPP

#include <fstream>
#include <sstream>

#include "chat_privacy_protocol.hpp"

namespace patchbay::chat::privacy {

using Grant = std::array<unsigned char, crypto_hash_sha256_BYTES>;
enum class Role : std::uint8_t { PUBLISHER, VIEWER };

struct Window {
    std::uint64_t opens;
    std::uint64_t expires;
};

[[nodiscard]] inline std::uint64_t wall_time( ) {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now( ).time_since_epoch( ))
            .count( ));
}

[[nodiscard]] inline bool active(Window window) {
    const auto NOW = wall_time( );
    return window.opens <= NOW && NOW < window.expires;
}

[[nodiscard]] inline std::optional<Grant> parse_grant(std::string_view text) {
    Grant bytes{ };
    if (text.size( ) != bytes.size( ) * 2 ||
        !std::ranges::all_of(text,
                             [](unsigned char byte) {
                                 return (byte >= '0' && byte <= '9') ||
                                        (byte >= 'a' && byte <= 'f');
                             }) ||
        sodium_hex2bin(bytes.data( ), bytes.size( ), text.data( ), text.size( ),
                       nullptr, nullptr, nullptr) != 0) {
        return std::nullopt;
    }
    return bytes;
}

[[nodiscard]] inline Grant digest(const Grant& token) {
    Grant hash{ };
    if (crypto_hash_sha256(hash.data( ), token.data( ), token.size( )) != 0) {
        throw std::runtime_error("could not hash private grant");
    }
    return hash;
}

[[nodiscard]] inline std::string grant_hex(const Grant& grant) {
    std::array<char, Grant{ }.size( ) * 2 + 1> text{ };
    sodium_bin2hex(text.data( ), text.size( ), grant.data( ), grant.size( ));
    return {text.data( ), text.size( ) - 1};
}

[[nodiscard]] inline std::vector<std::string> fields(const std::string& line) {
    std::istringstream       input(line);
    std::vector<std::string> result;
    for (std::string value; input >> value;) {
        result.push_back(std::move(value));
    }
    return result;
}

struct GrantHeader {
    Window window;
    Role   role;
    Grant  grant;
};

[[nodiscard]] inline GrantHeader parse_header(
    const std::vector<std::string>& row) {
    constexpr std::size_t HEADER_FIELDS = 4;
    if (row.size( ) >= HEADER_FIELDS) {
        const auto  OPENS   = parse_unsigned(row.front( ));
        const auto  EXPIRES = parse_unsigned(row.at(1));
        const auto& role    = row.at(2);
        const auto  GRANT   = parse_grant(row.at(HEADER_FIELDS - 1));
        if (OPENS && EXPIRES && *OPENS < *EXPIRES && GRANT &&
            (role == "p" || role == "v")) {
            return {.window = {.opens = *OPENS, .expires = *EXPIRES},
                    .role   = role == "p" ? Role::PUBLISHER : Role::VIEWER,
                    .grant  = *GRANT};
        }
    }
    throw std::invalid_argument("invalid peer grant record");
}

}  // namespace patchbay::chat::privacy

#endif
