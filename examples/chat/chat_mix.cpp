/*
 * run a forwarding peer or the private chat delivery endpoint. authenticate
 * uploads by their opaque tokens, publish packets through patchbay workers,
 * and broadcast the same fixed-size signed feed to all entry peers.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <deque>
#include <iostream>

#include "chat_mix_feed.hpp"
#include "chat_mix_links.hpp"
#include "chat_privacy_backend.hpp"

namespace patchbay::chat::mix {
namespace {

constexpr std::size_t QUEUE_SIZE   = 32;
constexpr auto        MAX_SLOT_AGE = std::chrono::seconds(8);
using Slot                         = privacy::Cell;

class Slots {
public:
    void push(const Slot& cell) {
        const std::scoped_lock LOCK(mutex);
        if (pending.size( ) == QUEUE_SIZE) {
            pending.pop_front( );
        }
        pending.push_back({.arrived = Clock::now( ), .cell = cell});
    }

    [[nodiscard]] std::optional<Slot> take( ) {
        const std::scoped_lock LOCK(mutex);
        const auto             NOW = Clock::now( );
        while (!pending.empty( ) &&
               NOW - pending.front( ).arrived > MAX_SLOT_AGE) {
            pending.pop_front( );
        }
        if (pending.empty( )) {
            return std::nullopt;
        }
        const auto CELL = pending.front( ).cell;
        pending.pop_front( );
        return CELL;
    }

private:
    struct Timed {
        Clock::time_point arrived;
        Slot              cell;
    };
    std::mutex        mutex;
    std::deque<Timed> pending;
};

struct Device {
    Token token{ };
    Slots upload;
    Slots download;
};

using Roster = std::map<std::string, Device>;

[[nodiscard]] Roster load_roster(const char* path) {
    std::ifstream file(path);
    Roster        roster;
    for (std::string line; std::getline(file, line);) {
        std::istringstream row(std::move(line));
        std::string        alias;
        std::string        token;
        std::string        extra;
        if (!(row >> alias >> token) || row >> extra ||
            roster.size( ) == privacy::MAX_DEVICES ||
            !privacy::alias_is_valid(alias)) {
            throw std::invalid_argument("invalid mix gateway roster");
        }
        const auto TOKEN = decode_token(token);
        if (std::ranges::any_of(roster, [&TOKEN](const auto& item) {
                return item.second.token == TOKEN;
            })) {
            throw std::invalid_argument("duplicate mix upload token");
        }
        const auto [device, added] = roster.try_emplace(alias);
        if (!added) {
            throw std::invalid_argument("duplicate mix publisher");
        }
        device->second.token = TOKEN;
    }
    if (file.bad( ) || roster.size( ) < privacy::MIN_DEVICES) {
        throw std::invalid_argument("could not load mix gateway roster");
    }
    return roster;
}

void incoming(Roster& roster, const mesh::Payload& payload) {
    Device* device = nullptr;
    for (auto& [alias, candidate] : roster) {
        if (sodium_memcmp(candidate.token.data( ), payload.data( ),
                          TOKEN_BYTES) == 0) {
            device = &candidate;
        }
    }
    if (device != nullptr) {
        Slot cell;
        std::ranges::copy(
            std::span(payload).subspan<TOKEN_BYTES, PRIVATE_SLOT_BYTES>( ),
            std::as_writable_bytes(std::span(cell)).begin( ));
        device->upload.push(cell);
    }
}

void publish(const std::stop_token& stop, const privacy::Backend& backend,
             const std::string& alias, Slots& upload,
             std::atomic<bool>& ready) {
    while (!stop.stop_requested( )) {
        auto publisher = backend.publisher(alias);
        ready          = publisher != nullptr;
        while (publisher && !stop.stop_requested( )) {
            const auto NEXT = Clock::now( ) + privacy::TICK;
            Slot       cell;
            if (const auto PACKET = upload.take( )) {
                cell = *PACKET;
            } else {
                randombytes_buf(cell.data( ), cell.size( ));
            }
            if (publisher->read(Clock::duration::zero( )) ||
                !publisher->open( ) ||
                !publisher->write({"MSG", privacy::encode_cell(cell)})) {
                break;
            }
            std::this_thread::sleep_until(NEXT);
        }
        ready = false;
        std::this_thread::sleep_for(POLL_INTERVAL);
    }
}

void broadcast(const std::stop_token& stop, Roster& roster,
               const SigningKey& signer, FeedCache& feed,
               const std::atomic<bool>& viewing) {
    std::uint64_t last = 0;
    while (!stop.stop_requested( )) {
        const auto NEXT = Clock::now( ) + privacy::TICK;
        const auto NOW  = milliseconds_now( );
        if (viewing && NOW > last) {
            Bulletin bulletin;
            randombytes_buf(bulletin.data( ), BODY_BYTES);
            auto bytes =
                std::span<unsigned char>(bulletin).subspan<STAMP_BYTES>( );
            for (auto& [alias, device] : roster) {
                if (const auto CELL = device.download.take( )) {
                    std::ranges::copy(*CELL, bytes.begin( ));
                }
                bytes = bytes.subspan<PRIVATE_SLOT_BYTES>( );
            }
            sign_bulletin(bulletin, signer, NOW);
            feed.update(std::move(bulletin));
            last = NOW;
        }
        std::this_thread::sleep_until(NEXT);
    }
}

void run_gateway(std::span<char*> args) {
    enum Argument : std::uint8_t {
        PROGRAM,
        MODE,
        ROUTES,
        SECRET,
        UDP,
        FEED,
        SIGNER,
        ROSTER,
        ORIGIN,
        WORKERS,
        ARGC
    };
    if (args.size( ) != ARGC) {
        throw std::invalid_argument(
            "usage: chat-mix gateway ROUTES SECRET UDP FEED SIGNER ROSTER "
            "ORIGIN WORKERS");
    }
    const auto             ROUTING     = load_directory(args[ROUTES], false);
    const auto             SIGNING_KEY = load_signing_key(args[SIGNER], true);
    const privacy::Backend BACKEND(args[ORIGIN], args[WORKERS]);
    auto                   roster    = load_roster(args[ROSTER]);
    const auto             LISTENERS = listen(args[FEED]);
    FeedCache              feed;
    std::atomic<bool>      viewing{false};
    std::array<std::atomic<bool>, privacy::MAX_DEVICES> publishing{ };
    std::vector<std::jthread>                           publishers;
    std::vector<std::string>                            aliases;
    for (auto& [alias, device] : roster) {
        auto& ready = publishing.at(publishers.size( ));
        publishers.emplace_back(
            [&BACKEND, &alias, &device, &ready](const std::stop_token& stop) {
                publish(stop, BACKEND, alias, device.upload, ready);
            });
        aliases.push_back(alias);
    }
    const std::jthread VIEWER([&](const std::stop_token& stop) {
        BACKEND.follow(stop, aliases, [&](const Frame& frame) {
            if (frame.size( ) != 3 || frame.front( ) != "MESSAGE") {
                return;
            }
            const auto DEVICE = roster.find(frame.at(1));
            const auto CELL   = privacy::decode_cell(frame.back( ));
            if (DEVICE != roster.end( ) && CELL) {
                DEVICE->second.download.push(*CELL);
                viewing = std::ranges::all_of(
                    std::span(publishing).first(aliases.size( )),
                    [](const auto& publisher) { return publisher.load( ); });
            }
        });
    });
    const std::jthread BULLETINS([&](const std::stop_token& stop) {
        broadcast(stop, roster, SIGNING_KEY, feed, viewing);
    });
    const std::jthread DOWNLOAD([&](const std::stop_token& stop) {
        serve(
            LISTENERS, [&](Channel& channel) { feed.serve_to(channel, stop); },
            stop);
    });
    forward(GATEWAY, ROUTING, args[SECRET], args[UDP],
            [&roster](const auto& payload) { incoming(roster, payload); });
}

void run_peer(std::span<char*> args) {
    enum Argument : std::uint8_t {
        PROGRAM,
        MODE,
        ID,
        ROUTES,
        SECRET,
        UDP,
        FEED,
        MIRROR,
        ARGC
    };
    if (args.size( ) != ARGC) {
        throw std::invalid_argument(
            "usage: chat-mix peer ID ROUTES SECRET UDP FEED MIRROR");
    }
    const auto    ID_TEXT = std::string_view(args[ID]);
    std::uint32_t id      = 0;
    const auto    RESULT =
        std::from_chars(ID_TEXT.data( ), ID_TEXT.data( ) + ID_TEXT.size( ), id);
    const auto ROUTING = load_directory(args[ROUTES], false);
    if (RESULT.ec != std::errc{ } ||
        RESULT.ptr != ID_TEXT.data( ) + ID_TEXT.size( ) || id == GATEWAY ||
        !ROUTING.contains(id)) {
        throw std::invalid_argument("invalid mix peer id");
    }
    const auto         LISTENERS = listen(args[FEED]);
    FeedCache          feed;
    const std::jthread MIRROR_FEED([&](const std::stop_token& stop) {
        mirror_feed(stop, args[MIRROR], feed);
    });
    const std::jthread DOWNLOAD([&](const std::stop_token& stop) {
        serve(
            LISTENERS, [&](Channel& channel) { feed.serve_to(channel, stop); },
            stop);
    });
    forward(id, ROUTING, args[SECRET], args[UDP], [](const auto&) {});
}

}  // namespace
}  // namespace patchbay::chat::mix

int main(int argc, char** argv) {
    using namespace patchbay::chat::mix;
    const auto ARGS = std::span(argv, static_cast<std::size_t>(argc));
    try {
        if (ARGS.size( ) > 1 && std::string_view(ARGS[1]) == "gateway") {
            run_gateway(ARGS);
        } else {
            run_peer(ARGS);
        }
    } catch (const std::exception& error) {
        std::cerr << error.what( ) << '\n';
        return 1;
    }
}
