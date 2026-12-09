/*
 * send private chat slots on independently chosen encrypted routes and
 * read the same signed bulletin as every other terminal. mix addresses
 * and feed keys come from the terminal's trusted deployment files.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_MIX_TERMINAL_HPP
#define PATCHBAY_EXAMPLE_CHAT_MIX_TERMINAL_HPP

#include <atomic>

#include "chat_mix_feed.hpp"
#include "chat_mix_links.hpp"
#include "chat_private.hpp"

namespace patchbay::chat::mix {

inline void upload(const std::stop_token& stop, const Directory& directory,
                   const Token& token, private_chat::Chat& chat) {
    Neighbors              neighbors(directory);
    std::vector<mesh::Hop> relays;
    for (const auto& [id, member] : directory) {
        if (id != GATEWAY) {
            relays.push_back(member.hop);
        }
    }
    const auto      COUNT = static_cast<std::uint32_t>(relays.size( ));
    mesh::SendPacer pacer(UPLOAD_INTERVAL, Clock::now( ));
    while (!stop.stop_requested( )) {
        std::this_thread::sleep_for(std::min(
            POLL_INTERVAL, std::chrono::ceil<std::chrono::milliseconds>(
                               pacer.next_deadline( ).value_or(Clock::now( )) -
                               Clock::now( ))));
        if (!pacer.take(Clock::now( )) || stop.stop_requested( )) {
            continue;
        }
        const auto FIRST  = randombytes_uniform(COUNT);
        auto       second = randombytes_uniform(COUNT - 1);
        if (second >= FIRST) {
            ++second;
        }
        const std::array ROUTE{relays.at(FIRST), relays.at(second),
                               directory.at(GATEWAY).hop};
        const auto       SLOT = privacy::decode_cell(chat.slot( ));
        if (!SLOT) {
            throw std::runtime_error("private chat returned an invalid slot");
        }
        mesh::Payload payload;
        randombytes_buf(payload.data( ), payload.size( ));
        std::ranges::copy(std::as_bytes(std::span(token)), payload.begin( ));
        std::ranges::copy(std::as_bytes(std::span(*SLOT)),
                          payload.begin( ) + TOKEN_BYTES);
        neighbors.send(ROUTE.front( ).id, mesh::seal(ROUTE, payload, false,
                                                     mesh::unix_seconds( )));
        sodium_memzero(payload.data( ), payload.size( ));
    }
}

[[nodiscard]] inline std::vector<std::string> feed_endpoints(
    std::string_view text) {
    std::vector<std::string> endpoints;
    for (;;) {
        const auto COMMA    = text.find(',');
        const auto ENDPOINT = text.substr(0, COMMA);
        static_cast<void>(parse_tcp_endpoint(ENDPOINT));
        if (endpoints.size( ) == MAX_PEERS ||
            std::ranges::find(endpoints, ENDPOINT) != endpoints.end( )) {
            throw std::invalid_argument("invalid mix feed endpoint list");
        }
        endpoints.emplace_back(ENDPOINT);
        if (COMMA == std::string_view::npos) {
            return endpoints;
        }
        text.remove_prefix(COMMA + 1);
    }
}

inline void read_feed(const std::stop_token&          stop,
                      const std::vector<std::string>& endpoints,
                      const SigningKey& verifier, private_chat::Chat& chat,
                      std::atomic<bool>& ready) {
    std::uint64_t last    = 0;
    auto          expires = Clock::now( ) + std::chrono::seconds(30);
    auto          aliases = chat.sources( );
    std::ranges::sort(aliases);
    const auto     COUNT     = static_cast<std::uint32_t>(endpoints.size( ));
    auto           index     = randombytes_uniform(COUNT);
    constexpr auto FRESHNESS = std::chrono::seconds(2);
    while (!stop.stop_requested( ) && Clock::now( ) < expires) {
        const auto CHANNEL = dial(endpoints.at(index));
        const auto ROTATE =
            Clock::now( ) + std::chrono::seconds(30 + randombytes_uniform(60));
        auto     fresh_until = Clock::now( ) + FRESHNESS;
        Bulletin bulletin;
        while (!stop.stop_requested( ) &&
               Clock::now( ) < std::min({expires, fresh_until, ROTATE}) &&
               CHANNEL && read_bulletin(*CHANNEL, bulletin)) {
            const auto STAMP = verify_bulletin(bulletin, verifier, last);
            if (!STAMP) {
                continue;
            }
            last    = *STAMP;
            expires = Clock::now( ) + std::chrono::milliseconds(MAX_FEED_AGE);
            fresh_until = Clock::now( ) + FRESHNESS;
            ready       = true;
            auto slots  = std::span<const unsigned char>(bulletin)
                             .subspan<STAMP_BYTES>( );
            for (const auto& alias : aliases) {
                chat.receive(
                    {"MESSAGE", alias,
                     privacy::encode_cell(slots.first<PRIVATE_SLOT_BYTES>( ))});
                slots = slots.subspan<PRIVATE_SLOT_BYTES>( );
            }
        }
        if (COUNT > 1) {
            const auto OTHER = randombytes_uniform(COUNT - 1);
            index            = OTHER >= index ? OTHER + 1 : OTHER;
        }
        std::this_thread::sleep_for(POLL_INTERVAL);
    }
    if (!stop.stop_requested( )) {
        throw std::runtime_error("mix feed timed out");
    }
}

template <typename Input>
void run_terminal(std::span<char*> args, const Input& input) {
    enum Argument : std::uint8_t {
        PROGRAM,
        OPTION,
        ROUTES,
        FEED,
        VERIFY_KEY,
        TOKEN,
        INVITE,
        ARGC
    };
    if (args.size( ) != ARGC) {
        throw std::invalid_argument(
            "usage: chat --anonymous ROUTES FEED VERIFY-KEY TOKEN INVITE");
    }
    const auto         ROUTING   = load_directory(args[ROUTES], true);
    const auto         VERIFIER  = load_signing_key(args[VERIFY_KEY], false);
    const auto         ENDPOINTS = feed_endpoints(args[FEED]);
    auto               token     = load_token(args[TOKEN]);
    private_chat::Chat chat(private_chat::load_invite(args[INVITE]));
    std::atomic<bool>  ready{false};
    std::atomic<bool>  failed{false};
    std::jthread       download([&](const std::stop_token& stop) {
        try {
            read_feed(stop, ENDPOINTS, VERIFIER, chat, ready);
        } catch (const std::exception&) {
            if (!stop.stop_requested( )) {
                failed = true;
            }
        }
    });
    while (!ready && !failed) {
        std::this_thread::sleep_for(POLL_INTERVAL);
    }
    if (failed) {
        throw std::runtime_error("could not start the mix feed");
    }
    std::jthread sender([&](const std::stop_token& stop) {
        try {
            upload(stop, ROUTING, token, chat);
        } catch (const std::exception&) {
            if (!stop.stop_requested( )) {
                failed = true;
            }
        }
    });
    std::cout << "Private mix connected. Use /rooms, /room NUMBER, /dm DEVICE, "
                 "or /quit.\n"
              << std::flush;
    input(chat, failed);
    sender.request_stop( );
    download.request_stop( );
    sender.join( );
    download.join( );
    sodium_memzero(token.data( ), token.size( ));
    if (failed) {
        throw std::runtime_error("private mix disconnected");
    }
}

}  // namespace patchbay::chat::mix

#endif
