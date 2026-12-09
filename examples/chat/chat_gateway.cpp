/*
 * authenticate terminals, associate each device certificate with its
 * provisioned source, and keep all patchbay placement and routing on the
 * internal network. return one fixed-size cell per feed at each tick.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <deque>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>

#include "chat_privacy_backend.hpp"
#include "chat_privacy_tls.hpp"

namespace patchbay::chat::privacy {
namespace {

constexpr std::size_t MAX_BUFFERED = 4;
constexpr auto        MAX_SLOT_AGE = TICK * static_cast<int>(MAX_BUFFERED);

struct Roster {
    std::vector<std::string>           aliases;
    std::map<Fingerprint, std::string> certificates;
};

[[nodiscard]] Roster load_roster(const char*                  filename,
                                 const std::filesystem::path& certificates) {
    std::ifstream input(filename);
    Roster        roster;
    for (std::string alias; std::getline(input, alias);) {
        if (roster.aliases.size( ) == MAX_DEVICES || !alias_is_valid(alias) ||
            std::ranges::find(roster.aliases, alias) != roster.aliases.end( )) {
            throw std::invalid_argument("invalid private gateway roster");
        }
        const auto FILE = certificates /
                          (std::to_string(roster.aliases.size( ) + 1) + ".crt");
        if (!roster.certificates
                 .emplace(certificate_fingerprint(FILE.c_str( )), alias)
                 .second) {
            throw std::invalid_argument(
                "duplicate private gateway device certificate");
        }
        roster.aliases.push_back(std::move(alias));
    }
    if (input.bad( ) || roster.aliases.size( ) < MIN_DEVICES) {
        throw std::invalid_argument("could not load private gateway roster");
    }
    return roster;
}

class Feeds {
public:
    explicit Feeds(const std::vector<std::string>& aliases)
        : aliases(aliases), queues(aliases.size( )) {}

    void receive(const Frame& frame) {
        constexpr std::size_t MESSAGE_FIELDS = 3;
        if (frame.size( ) != MESSAGE_FIELDS || frame.front( ) != "MESSAGE") {
            return;
        }
        const auto SOURCE = std::ranges::find(aliases, frame.at(1));
        if (SOURCE == aliases.end( )) {
            return;
        }
        auto cell = decode_cell(frame.back( ));
        if (!cell) {
            return;
        }
        const std::scoped_lock LOCK(mutex);
        auto&                  queue =
            queues.at(static_cast<std::size_t>(SOURCE - aliases.begin( )));
        if (queue.size( ) == MAX_BUFFERED) {
            queue.pop_front( );
        }
        queue.push_back({.arrived = Clock::now( ), .cell = *cell});
    }

    void fill(std::span<unsigned char> bundle) {
        const std::scoped_lock LOCK(mutex);
        const auto             NOW = Clock::now( );
        for (auto& queue : queues) {
            auto cell = bundle.first<PRIVATE_SLOT_BYTES>( );
            bundle    = bundle.subspan<PRIVATE_SLOT_BYTES>( );
            while (!queue.empty( ) &&
                   NOW - queue.front( ).arrived > MAX_SLOT_AGE) {
                queue.pop_front( );
            }
            if (queue.empty( )) {
                randombytes_buf(cell.data( ), cell.size( ));
            } else {
                std::ranges::copy(queue.front( ).cell, cell.begin( ));
                queue.pop_front( );
            }
        }
    }

private:
    struct Received {
        Clock::time_point arrived;
        Cell              cell;
    };

    const std::vector<std::string>&   aliases;
    std::vector<std::deque<Received>> queues;
    std::mutex                        mutex;
};

void exchange(const TlsStream& terminal, Channel& publisher, Feeds& feeds,
              std::size_t count) {
    auto                       next = Clock::now( ) + TICK;
    std::vector<unsigned char> bundle(count * PRIVATE_SLOT_BYTES);
    Cell                       uplink{ };
    while (terminal.read(uplink, Clock::now( ) + IO_TIMEOUT)) {
        if (publisher.read(Clock::duration::zero( )) || !publisher.open( ) ||
            !publisher.write({"MSG", encode_cell(uplink)})) {
            return;
        }
        std::this_thread::sleep_until(next);
        feeds.fill(bundle);
        if (!terminal.write(bundle, Clock::now( ) + IO_TIMEOUT)) {
            return;
        }
        next += TICK;
        if (next < Clock::now( )) {
            next = Clock::now( ) + TICK;
        }
    }
}

void handle(Channel& entry, const TlsContext& tls, const Roster& roster,
            const Backend& backend) {
    const TlsStream TERMINAL(tls, entry.native_handle( ));
    if (!TERMINAL.accept( )) {
        return;
    }
    const auto DEVICE = roster.certificates.find(TERMINAL.peer_fingerprint( ));
    if (DEVICE == roster.certificates.end( )) {
        return;
    }
    const auto  PROOF = prove_cohort(DEVICE->second, roster.aliases);
    CohortProof presented{ };
    if (!TERMINAL.read(presented, Clock::now( ) + IO_TIMEOUT) ||
        presented != PROOF) {
        return;
    }
    const auto PUBLISHER = backend.publisher(DEVICE->second);
    if (!PUBLISHER) {
        return;
    }
    Feeds              feeds(roster.aliases);
    const std::jthread VIEWER([&](const std::stop_token& stop) {
        try {
            backend.follow(stop, roster.aliases, [&feeds](const auto& frame) {
                feeds.receive(frame);
            });
        } catch (const std::exception&) {
            entry.interrupt( );
        }
    });
    if (TERMINAL.write(READY, Clock::now( ) + IO_TIMEOUT)) {
        exchange(TERMINAL, *PUBLISHER, feeds, roster.aliases.size( ));
    }
}

void run(std::span<char*> args) {
    enum Argument : std::uint8_t {
        PROGRAM,
        LISTEN,
        ORIGIN,
        WORKERS,
        CERTIFICATE_FILE,
        KEY_FILE,
        DEVICE_CA,
        ROSTER_FILE,
        CERTIFICATE_DIRECTORY,
        ARGC
    };
    if (args.size( ) != ARGC) {
        throw std::invalid_argument(
            "usage: chat-gateway LISTEN ORIGIN WORKERS CERT KEY DEVICE-CA "
            "ROSTER DEVICE-CERT-DIRECTORY");
    }
    if (sodium_init( ) < 0) {
        throw std::runtime_error("could not initialize gateway crypto");
    }
    ignore_sigpipe( );
    const auto ROSTER =
        load_roster(args[ROSTER_FILE], args[CERTIFICATE_DIRECTORY]);
    const auto    TLS = tls_context({.ca          = args[DEVICE_CA],
                                     .certificate = args[CERTIFICATE_FILE],
                                     .key         = args[KEY_FILE]},
                                    true);
    const Backend BACKEND(args[ORIGIN], args[WORKERS]);
    serve(args[LISTEN],
          [&](Channel& entry) { handle(entry, TLS, ROSTER, BACKEND); });
}

}  // namespace
}  // namespace patchbay::chat::privacy

int main(int argc, char** argv) {
    try {
        patchbay::chat::privacy::run(
            std::span(argv, static_cast<std::size_t>(argc)));
    } catch (const std::exception& error) {
        std::cerr << error.what( ) << '\n';
        return 1;
    }
}
