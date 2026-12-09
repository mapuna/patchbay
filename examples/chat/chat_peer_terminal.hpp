/*
 * keep the private chat state on the terminal while publisher and viewer
 * attachments move independently. select eligible routes at random, pin
 * the selected peer before sending a grant, and fill idle records with cover.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_PEER_TERMINAL_HPP
#define PATCHBAY_EXAMPLE_CHAT_PEER_TERMINAL_HPP

#include <atomic>
#include <cstdlib>
#include <thread>

#include "chat_peer_protocol.hpp"
#include "chat_privacy_tls.hpp"
#include "chat_private.hpp"

namespace patchbay::chat::privacy {

struct EntryRoutes {
    std::string              address;
    std::vector<Fingerprint> peers;
};

[[nodiscard]] inline std::vector<EntryRoutes> load_entries(const char* path) {
    std::ifstream            input(path);
    std::vector<EntryRoutes> entries;
    for (std::string line; std::getline(input, line);) {
        auto                  row        = fields(line);
        constexpr std::size_t MIN_FIELDS = 3;
        constexpr std::size_t MAX_FIELDS = 256;
        if (row.size( ) < MIN_FIELDS || row.size( ) > MAX_FIELDS ||
            entries.size( ) >= MAX_FIELDS) {
            throw std::invalid_argument(
                "each peer entry requires at least two serving choices");
        }
        static_cast<void>(parse_tcp_endpoint(row.front( )));
        EntryRoutes entry{.address = std::move(row.front( )), .peers = {}};
        for (const auto& pin : std::span(row).subspan(1)) {
            const auto FINGERPRINT = parse_grant(pin);
            if (!FINGERPRINT || std::ranges::find(entry.peers, *FINGERPRINT) !=
                                    entry.peers.end( )) {
                throw std::invalid_argument(
                    "invalid or duplicate peer certificate pin");
            }
            entry.peers.push_back(*FINGERPRINT);
        }
        entries.push_back(std::move(entry));
    }
    if (input.bad( ) || entries.empty( )) {
        throw std::invalid_argument("could not read peer entries");
    }
    return entries;
}

struct ClientGrant {
    Window                   window;
    Grant                    token;
    std::vector<std::size_t> order;
};

struct Wallet {
    std::vector<ClientGrant> publisher;
    std::vector<ClientGrant> viewer;
};

[[nodiscard]] inline Wallet load_wallet(const char* path, std::size_t count) {
    std::ifstream         input(path);
    Wallet                wallet;
    constexpr std::size_t ORDER = 4;
    for (std::string line; std::getline(input, line);) {
        auto row    = fields(line);
        auto header = parse_header(row);
        if (row.size( ) != ORDER + count) {
            throw std::invalid_argument(
                "peer grant does not match the invitation size");
        }
        ClientGrant grant{
            .window = header.window, .token = header.grant, .order = {}};
        for (const auto& field : std::span(row).subspan(ORDER)) {
            const auto INDEX = parse_unsigned(field);
            if (!INDEX || *INDEX >= count ||
                std::ranges::find(grant.order,
                                  static_cast<std::size_t>(*INDEX)) !=
                    grant.order.end( )) {
                throw std::invalid_argument("invalid peer grant feed order");
            }
            grant.order.push_back(static_cast<std::size_t>(*INDEX));
        }
        auto& grants =
            header.role == Role::PUBLISHER ? wallet.publisher : wallet.viewer;
        grants.push_back(std::move(grant));
    }
    if (input.bad( ) || wallet.publisher.empty( ) || wallet.viewer.empty( )) {
        throw std::invalid_argument("could not read peer grant wallet");
    }
    return wallet;
}

[[nodiscard]] inline unsigned int seconds_setting(const char*  name,
                                                  unsigned int fallback) {
    // only called during terminal startup, before either attachment starts.
    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    const char* const VALUE = std::getenv(name);
    if (VALUE == nullptr) {
        return fallback;
    }
    constexpr auto MAX_SECONDS = 3600U;
    const auto     SECONDS     = parse_unsigned(VALUE);
    if (!SECONDS || *SECONDS > MAX_SECONDS) {
        throw std::invalid_argument("invalid peer hopping interval");
    }
    return static_cast<unsigned int>(*SECONDS);
}

[[nodiscard]] inline Clock::time_point next_hop(unsigned int seconds) {
    if (seconds == 0) {
        return Clock::time_point::max( );
    }
    return Clock::now( ) +
           std::chrono::seconds(seconds + randombytes_uniform(seconds));
}

[[nodiscard]] inline std::size_t other_index(std::size_t count,
                                             std::size_t previous) {
    if (count <= 1) {
        return 0;
    }
    const auto INDEX =
        randombytes_uniform(static_cast<unsigned int>(count - 1));
    return INDEX < previous ? INDEX : INDEX + 1;
}

struct Hops {
    std::atomic<unsigned int> publisher = 0;
    std::atomic<unsigned int> viewer    = 0;
    std::atomic<unsigned int> entry     = 0;
};

template <typename Continue>
void peer_rounds(const TlsStream& stream, private_chat::Chat& chat,
                 const ClientGrant& grant, Role role,
                 const Continue& continue_stream) {
    std::vector<unsigned char> bundle(grant.order.size( ) * PRIVATE_SLOT_BYTES);
    while (continue_stream( )) {
        const auto NEXT = Clock::now( ) + TICK;
        Cell       upstream{ };
        if (role == Role::PUBLISHER) {
            const auto CELL = decode_cell(chat.slot( ));
            if (!CELL) {
                return;
            }
            upstream = *CELL;
        } else {
            randombytes_buf(upstream.data( ), upstream.size( ));
        }
        if (!stream.write(upstream, Clock::now( ) + IO_TIMEOUT) ||
            !stream.read(bundle, Clock::now( ) + IO_TIMEOUT)) {
            return;
        }
        if (role == Role::VIEWER) {
            auto cells = std::span<const unsigned char>(bundle);
            for (const auto INDEX : grant.order) {
                chat.receive({"MESSAGE", chat.sources( ).at(INDEX),
                              encode_cell(cells.first<PRIVATE_SLOT_BYTES>( ))});
                cells = cells.subspan<PRIVATE_SLOT_BYTES>( );
            }
        }
        std::this_thread::sleep_until(NEXT);
    }
}

[[nodiscard]] inline std::optional<std::size_t> random_route(
    const EntryRoutes& entry, const std::optional<Fingerprint>& previous,
    const std::vector<std::size_t>& tried) {
    std::vector<std::size_t> eligible;
    for (std::size_t index = 0; index < entry.peers.size( ); ++index) {
        if (entry.peers.at(index) != previous &&
            std::ranges::find(tried, index) == tried.end( )) {
            eligible.push_back(index);
        }
    }
    if (eligible.empty( )) {
        return std::nullopt;
    }
    return eligible.at(
        randombytes_uniform(static_cast<unsigned int>(eligible.size( ))));
}

[[nodiscard]] inline std::unique_ptr<Channel> dial_entry(
    const EntryRoutes& entry, std::size_t route) {
    auto       socket  = dial(entry.address);
    const auto ORDINAL = static_cast<unsigned char>(route);
    if (!socket || ::send(socket->native_handle( ), &ORDINAL, sizeof(ORDINAL),
                          MSG_NOSIGNAL) != sizeof(ORDINAL)) {
        return nullptr;
    }
    return socket;
}

struct PeerSession {
    const std::vector<EntryRoutes>& entries;
    const TlsContext&               context;
    const char*                     name;
    private_chat::Chat&             chat;
    const Hops&                     hops;
    unsigned int                    serve_seconds;
    unsigned int                    entry_seconds;
};

inline void run_role(const PeerSession& session, const std::stop_token& stop,
                     std::vector<ClientGrant> grants, Role role,
                     std::size_t entry_index) {
    constexpr auto RETRY          = std::chrono::milliseconds(250);
    constexpr auto ATTACH_TIMEOUT = std::chrono::seconds(17);
    const auto&    hops =
        role == Role::PUBLISHER ? session.hops.publisher : session.hops.viewer;
    auto                       entry_generation = session.hops.entry.load( );
    auto                       entry_until = next_hop(session.entry_seconds);
    std::optional<Fingerprint> previous;
    std::vector<std::size_t>   tried;
    bool                       connected = false;
    while (!stop.stop_requested( )) {
        const auto NOW = wall_time( );
        std::erase_if(grants, [NOW](const auto& grant) {
            return grant.window.expires <= NOW;
        });
        if (grants.empty( )) {
            throw std::runtime_error("peer hopping grants exhausted");
        }
        const auto GRANT = std::ranges::find_if(
            grants, [](const auto& grant) { return active(grant.window); });
        if (GRANT == grants.end( )) {
            std::this_thread::sleep_for(RETRY);
            continue;
        }
        if (session.hops.entry != entry_generation ||
            Clock::now( ) >= entry_until) {
            entry_index = other_index(session.entries.size( ), entry_index);
            entry_generation = session.hops.entry;
            entry_until      = next_hop(session.entry_seconds);
            tried.clear( );
        }
        const auto& entry = session.entries.at(entry_index);
        const auto  ROUTE = random_route(entry, previous, tried);
        if (!ROUTE) {
            entry_index = other_index(session.entries.size( ), entry_index);
            tried.clear( );
            std::this_thread::sleep_for(RETRY);
            continue;
        }
        tried.push_back(*ROUTE);
        const auto GENERATION = hops.load( );
        auto       socket     = dial_entry(entry, *ROUTE);
        if (!socket) {
            std::this_thread::sleep_for(RETRY);
            continue;
        }
        const TlsStream STREAM(session.context, socket->native_handle( ),
                               PrivacyTransport::PEER_HOPPING);
        if (!STREAM.connect(session.name) ||
            STREAM.peer_fingerprint( ) != entry.peers.at(*ROUTE)) {
            std::this_thread::sleep_for(RETRY);
            continue;
        }
        auto grant = std::move(*GRANT);
        grants.erase(GRANT);
        std::array<unsigned char, READY.size( )> ready{ };
        if (!STREAM.write(grant.token, Clock::now( ) + IO_TIMEOUT) ||
            !STREAM.read(ready, Clock::now( ) + ATTACH_TIMEOUT) ||
            ready != READY) {
            std::this_thread::sleep_for(RETRY);
            continue;
        }
        tried.clear( );
        previous = entry.peers.at(*ROUTE);
        std::osyncstream(std::cout)
            << (role == Role::PUBLISHER ? "Publisher " : "Viewer ")
            << (connected ? "hopped.\n" : "attached.\n") << std::flush;
        connected              = true;
        const auto SERVE_UNTIL = next_hop(session.serve_seconds);
        peer_rounds(STREAM, session.chat, grant, role, [&] {
            const auto NOW = Clock::now( );
            return !stop.stop_requested( ) && active(grant.window) &&
                   NOW < SERVE_UNTIL && NOW < entry_until &&
                   hops == GENERATION && session.hops.entry == entry_generation;
        });
    }
}

}  // namespace patchbay::chat::privacy

#endif
