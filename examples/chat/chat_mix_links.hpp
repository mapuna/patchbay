/*
 * connect the optional mix peer to linux datagram sockets. read the
 * deployment's pinned route directory, and keep the delivery endpoint
 * out of client directories.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_MIX_LINKS_HPP
#define PATCHBAY_EXAMPLE_CHAT_MIX_LINKS_HPP

#include <netinet/in.h>
#include <openssl/evp.h>
#include <sodium.h>

#include <bitset>
#include <filesystem>
#include <fstream>
#include <patchbay/anonymity/peer.hpp>
#include <set>
#include <sstream>

#include "chat_socket.hpp"

namespace patchbay::chat::mix {

namespace mesh                          = patchbay::anonymity;
constexpr std::size_t   MAX_PEERS       = 16;
constexpr std::uint32_t GATEWAY         = 1;
constexpr auto          UPLOAD_INTERVAL = std::chrono::milliseconds(360);
constexpr auto          LINK_INTERVAL   = std::chrono::milliseconds(32);
constexpr auto          MIX_DELAY       = std::chrono::milliseconds(110);

constexpr std::size_t TOKEN_BYTES     = 32;
constexpr std::size_t TOKEN_HEX_BYTES = TOKEN_BYTES * 2;
using Token                           = std::array<unsigned char, TOKEN_BYTES>;
static_assert(TOKEN_BYTES + PRIVATE_SLOT_BYTES <= mesh::PAYLOAD_BYTES);

[[nodiscard]] inline Token decode_token(const std::string& text) {
    Token token{ };
    if (text.size( ) != TOKEN_HEX_BYTES ||
        sodium_hex2bin(token.data( ), token.size( ), text.data( ), text.size( ),
                       nullptr, nullptr, nullptr) != 0) {
        throw std::invalid_argument("invalid mix upload token");
    }
    return token;
}

[[nodiscard]] inline Token load_token(const char* path) {
    std::ifstream file(path);
    std::string   line;
    if (!std::getline(file, line)) {
        throw std::invalid_argument("could not read mix upload token");
    }
    return decode_token(line);
}

struct Member {
    mesh::Hop   hop;
    std::string address;
};

using Directory = std::map<std::uint32_t, Member>;

[[nodiscard]] inline Directory load_directory(const std::filesystem::path& path,
                                              bool client) {
    std::ifstream         file(path);
    Directory             directory;
    std::set<std::string> operators;
    std::set<std::string> addresses;
    for (std::string line; std::getline(file, line);) {
        std::istringstream row(std::move(line));
        std::uint32_t      id = 0;
        std::string        owner;
        std::string        endpoint;
        std::string        key;
        std::string        extra;
        if (!(row >> id >> owner >> endpoint >> key) || row >> extra ||
            id == mesh::DELIVER || id == mesh::DROP ||
            directory.size( ) == MAX_PEERS || !name_is_valid(owner) ||
            !operators.insert(owner).second ||
            !addresses.insert(endpoint).second ||
            ((endpoint == "-") != (client && id == GATEWAY))) {
            throw std::invalid_argument("invalid mix directory");
        }
        if (endpoint != "-") {
            static_cast<void>(parse_tcp_endpoint(endpoint));
        }
        auto public_key =
            mesh::load_kem_key((path.parent_path( ) / key).string( ), false);
        if (std::ranges::any_of(directory, [&public_key](const auto& item) {
                return EVP_PKEY_eq(public_key.get( ),
                                   item.second.hop.key.get( )) == 1;
            })) {
            throw std::invalid_argument(
                "mix peers must use distinct public keys");
        }
        if (!directory
                 .try_emplace(id,
                              mesh::Hop{.id = id, .key = std::move(public_key)},
                              std::move(endpoint))
                 .second) {
            throw std::invalid_argument("duplicate mix peer id");
        }
    }
    if (file.bad( ) || !directory.contains(GATEWAY) || directory.size( ) < 3) {
        throw std::invalid_argument(
            "mix directory requires at least two distinct relays");
    }
    return directory;
}

[[nodiscard]] inline std::vector<Socket> datagrams(std::string_view endpoint,
                                                   bool             local) {
    const auto          ADDRESSES = endpoint_addresses(endpoint, local);
    std::vector<Socket> sockets;
    for (auto* address = ADDRESSES.get( ); address != nullptr;
         address       = address->ai_next) {
        Socket socket(::socket(address->ai_family,
                               SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
        if (socket.get( ) < 0) {
            continue;
        }
        constexpr int ENABLED = 1;
        if (address->ai_family == AF_INET6 &&
            ::setsockopt(socket.get( ), IPPROTO_IPV6, IPV6_V6ONLY, &ENABLED,
                         sizeof(ENABLED)) != 0) {
            continue;
        }
        const int STATUS =
            local ? ::bind(socket.get( ), address->ai_addr, address->ai_addrlen)
                  : ::connect(socket.get( ), address->ai_addr,
                              address->ai_addrlen);
        if (STATUS == 0) {
            sockets.push_back(std::move(socket));
        }
    }
    if (local && sockets.empty( )) {
        throw std::runtime_error("could not open mix datagram endpoint");
    }
    return sockets;
}

constexpr std::size_t SEGMENT_BYTES = 1024;
constexpr std::size_t SEGMENTS      = mesh::CELL_BYTES / SEGMENT_BYTES;
static_assert(SEGMENTS * SEGMENT_BYTES == mesh::CELL_BYTES && SEGMENTS <= 256);
using TransferId                     = std::array<std::byte, 16>;
constexpr std::size_t SEGMENT_HEADER = 1 + TransferId{ }.size( );
using Segment = std::array<std::byte, SEGMENT_HEADER + SEGMENT_BYTES>;

[[nodiscard]] inline bool send_cell(const std::vector<Socket>& sockets,
                                    const mesh::Cell&          cell) {
    for (const auto& socket : sockets) {
        Segment segment;
        auto    bytes = std::span(segment);
        randombytes_buf(bytes.subspan<1, TransferId{ }.size( )>( ).data( ),
                        TransferId{ }.size( ));
        std::size_t index = 0;
        for (; index < SEGMENTS; ++index) {
            segment.front( ) = static_cast<std::byte>(index);
            std::ranges::copy(
                std::span(cell).subspan(index * SEGMENT_BYTES, SEGMENT_BYTES),
                bytes.subspan<SEGMENT_HEADER>( ).begin( ));
            if (::send(socket.get( ), segment.data( ), segment.size( ),
                       MSG_NOSIGNAL) != static_cast<ssize_t>(segment.size( ))) {
                break;
            }
        }
        if (index == SEGMENTS) {
            return true;
        }
    }
    return false;
}

class Reassembly {
public:
    [[nodiscard]] std::optional<mesh::Cell> receive(const Segment&    segment,
                                                    Clock::time_point now) {
        const auto INDEX = std::to_integer<std::size_t>(segment.front( ));
        if (INDEX >= SEGMENTS) {
            return std::nullopt;
        }
        const auto BYTES = std::span(segment);
        TransferId id;
        std::ranges::copy(BYTES.subspan<1, TransferId{ }.size( )>( ),
                          id.begin( ));
        std::erase_if(pending, [now](const auto& flight) {
            return flight.second.expires <= now;
        });
        auto item = pending.find(id);
        if (item == pending.end( )) {
            constexpr std::size_t LIMIT   = 128;
            constexpr auto        TIMEOUT = std::chrono::seconds(2);
            if (pending.size( ) == LIMIT) {
                return std::nullopt;
            }
            item = pending.try_emplace(id, Pending{.expires = now + TIMEOUT})
                       .first;
        }
        auto& transfer = item->second;
        if (!transfer.received.test(INDEX)) {
            std::ranges::copy(BYTES.subspan<SEGMENT_HEADER>( ),
                              std::span(transfer.cell)
                                  .subspan(INDEX * SEGMENT_BYTES)
                                  .begin( ));
            transfer.received.set(INDEX);
        }
        if (!transfer.received.all( )) {
            return std::nullopt;
        }
        const auto PACKET = transfer.cell;
        pending.erase(item);
        return PACKET;
    }

private:
    struct Pending {
        Clock::time_point     expires;
        std::bitset<SEGMENTS> received{ };
        mesh::Cell            cell{ };
    };
    std::map<TransferId, Pending> pending;
};

class Neighbors {
public:
    explicit Neighbors(const Directory& directory) : directory(directory) {}

    void send(std::uint32_t id, const mesh::Cell& cell) {
        auto&      link = links[id];
        const auto NOW  = Clock::now( );
        if (NOW >= link.refresh) {
            auto sockets = datagrams(directory.at(id).address, false);
            if (!sockets.empty( )) {
                link.sockets.swap(sockets);
            }
            link.refresh =
                NOW + (link.sockets.empty( ) ? std::chrono::seconds(1)
                                             : std::chrono::seconds(30));
        }
        static_cast<void>(send_cell(link.sockets, cell));
    }

private:
    struct Link {
        std::vector<Socket> sockets;
        Clock::time_point   refresh{ };
    };
    const Directory&              directory;
    std::map<std::uint32_t, Link> links;
};

template <typename Deliver>
void forward(std::uint32_t self, const Directory& directory,
             const std::string& secret, std::string_view endpoint,
             const Deliver& deliver) {
    const auto             LOCAL = datagrams(endpoint, true);
    Neighbors              neighbors(directory);
    std::vector<mesh::Hop> hops;
    if (self != GATEWAY) {
        for (const auto& [id, member] : directory) {
            if (id != self) {
                hops.push_back(member.hop);
            }
        }
    }
    constexpr mesh::MixOptions QUEUE{.capacity = 128, .mean_delay = MIX_DELAY};
    auto                       key = mesh::load_kem_key(secret, true);
    if (EVP_PKEY_eq(key.get( ), directory.at(self).hop.key.get( )) != 1) {
        throw std::invalid_argument(
            "mix private key and directory entry differ");
    }
    mesh::Peer          peer(std::move(key), hops,
                             {.queue         = QUEUE,
                              .send_interval = LINK_INTERVAL,
                              .delivery      = self == GATEWAY},
                             Clock::now( ));
    Reassembly          fragments;
    std::vector<pollfd> poll_items;
    for (const auto& listener : LOCAL) {
        poll_items.push_back(
            {.fd = listener.get( ), .events = POLLIN, .revents = 0});
    }
    for (;;) {
        const auto NOW = Clock::now( );
        peer.poll(NOW, mesh::unix_seconds( ),
                  [&neighbors](auto id, const auto& cell) {
                      neighbors.send(id, cell);
                  });
        const auto WAIT = std::max(
            Clock::now( ), peer.next_send( ).value_or(NOW + POLL_INTERVAL));
        if (!sockets_ready(poll_items, WAIT)) {
            continue;
        }
        for (const auto& item : poll_items) {
            if ((static_cast<unsigned short>(item.revents) & POLLIN) == 0U) {
                continue;
            }
            // service a bounded burst before checking the send clocks again.
            for (std::size_t attempt = 0; attempt < 4 * SEGMENTS; ++attempt) {
                Segment    segment;
                const auto READ = ::recv(item.fd, segment.data( ),
                                         segment.size( ), MSG_TRUNC);
                if (READ < 0) {
                    break;
                }
                if (READ != static_cast<ssize_t>(segment.size( ))) {
                    continue;
                }
                const auto RECEIVED = Clock::now( );
                const auto CELL     = fragments.receive(segment, RECEIVED);
                if (CELL) {
                    if (const auto PAYLOAD = peer.receive(
                            *CELL, RECEIVED, mesh::unix_seconds( ))) {
                        deliver(*PAYLOAD);
                    }
                }
            }
        }
    }
}

}  // namespace patchbay::chat::mix

#endif
