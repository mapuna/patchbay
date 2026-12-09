/*
 * run the text terminal client. keep the publisher socket separate from
 * the viewer socket, follow admission tickets to the chosen worker, and
 * restore the desired subscriptions after a viewer reconnects. private
 * sessions publish fixed-size slots and follow the full invited cohort.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <atomic>
#include <functional>
#include <iomanip>
#include <iostream>
#include <random>
#include <set>
#include <sstream>
#include <syncstream>
#include <thread>
#include <utility>

#include "chat_socket.hpp"
#ifdef PATCHBAY_CHAT_PRIVATE
#include "chat_peer_terminal.hpp"
#include "chat_privacy_protocol.hpp"
#include "chat_privacy_tls.hpp"
#include "chat_private.hpp"
#endif
#ifdef PATCHBAY_CHAT_MIX
#include "chat_mix_terminal.hpp"
#endif

namespace patchbay::chat {
namespace {

constexpr auto        RETRY_DELAY          = std::chrono::milliseconds(200);
constexpr auto        STARTUP_LIMIT        = std::chrono::seconds(15);
constexpr auto        HEARTBEAT            = std::chrono::seconds(1);
constexpr auto        VIEW_TIMEOUT         = std::chrono::seconds(5);
constexpr std::size_t NAME_FIELD           = 3;
constexpr std::size_t PUBLISH_WORKER_FIELD = 4;
constexpr std::size_t VIEW_WORKER_FIELD    = 5;
constexpr std::size_t TEXT_FRAME_FIELDS    = 3;

[[nodiscard]] std::string viewer_id( ) {
    std::random_device entropy;
    std::ostringstream name;
    name << "viewer-" << std::hex << entropy( ) << '-' << entropy( );
    return std::move(name).str( );
}

[[nodiscard]] std::vector<std::string> ingress_addresses(
    std::string_view argument) {
    std::vector<std::string> addresses;
    for (;;) {
        const auto NEXT = argument.find(',');
        addresses.emplace_back(argument.substr(0, NEXT));
        if (NEXT == std::string_view::npos) {
            return addresses;
        }
        argument.remove_prefix(NEXT + 1);
    }
}

[[nodiscard]] std::unique_ptr<Channel> publish(std::string_view origin,
                                               std::string_view name) {
    auto socket = dial(origin);
    if (socket && socket->write({"PUBLISH", name})) {
        const auto READY = socket->read( );
        if (READY && READY->front( ) == "PUBLISHING") {
            return socket;
        }
    }
    throw std::runtime_error(
        "publisher could not connect, or this name is in use");
}

void enroll(const std::vector<std::string>& entrances, std::string_view name,
            std::string_view preferred) {
    const auto UNTIL = Clock::now( ) + STARTUP_LIMIT;
    while (Clock::now( ) < UNTIL) {
        for (const auto& endpoint : entrances) {
            auto socket = dial(endpoint);
            if (!socket) {
                continue;
            }
            const bool SENT =
                preferred.empty( )
                    ? socket->write({"REGISTER", name})
                    : socket->write({"REGISTER", name, preferred});
            const auto REPLY = SENT ? socket->read( ) : std::nullopt;
            if (REPLY && REPLY->size( ) == TEXT_FRAME_FIELDS &&
                REPLY->front( ) == "OWNER") {
                std::cout << "Publishing as " << name << " through "
                          << REPLY->at(2) << '\n';
                return;
            }
        }
        std::this_thread::sleep_for(RETRY_DELAY);
    }
    throw std::runtime_error("source could not be placed");
}

class Viewer {
public:
    using Delivery = std::function<void(const Frame&)>;

    Viewer(std::vector<std::string> entrances, std::string first_destination,
           std::set<std::string> subscriptions = { }, Delivery delivery = { })
        : ingress(std::move(entrances)),
          preferred(std::move(first_destination)),
          session(viewer_id( )),
          desired(std::move(subscriptions)),
          delivery(std::move(delivery)),
          reader([this](const std::stop_token& stop) { receive(stop); }) {}

    void command(std::string_view command, std::string_view argument) {
        const std::scoped_lock LOCK(mutex);
        if (command == "/sub" || command == "/unsub") {
            if (!name_is_valid(argument)) {
                std::osyncstream(std::cout) << "Enter a source name.\n";
                return;
            }
            const bool SUBSCRIBE = command == "/sub";
            if (SUBSCRIBE) {
                desired.insert(std::string(argument));
            } else {
                desired.erase(std::string(argument));
            }
            if (socket != nullptr) {
                static_cast<void>(
                    socket->write({SUBSCRIBE ? "SUB" : "UNSUB", argument}));
            }
        } else if (command == "/where") {
            std::osyncstream(std::cout)
                << "Viewing through "
                << (destination.empty( ) ? "no worker yet" : destination)
                << '\n';
        } else if (command == "/list" && socket != nullptr) {
            static_cast<void>(socket->write({"LIST"}));
        } else if (command == "/help") {
            std::osyncstream(std::cout)
                << "/list  /sub NAME  /unsub NAME  /where  /quit\n";
        } else {
            std::osyncstream(std::cout)
                << "Unknown or unavailable command. Use /help.\n";
        }
    }

private:
    [[nodiscard]] std::unique_ptr<Channel> open(std::uint64_t& generation,
                                                std::string&   previous) {
        const auto GENERATION = std::to_string(generation);
        for (const auto& endpoint : ingress) {
            auto entry = dial(endpoint);
            if (!entry) {
                continue;
            }
            bool sent = false;
            if (!previous.empty( )) {
                sent = entry->write(
                    {"ADMIT_OTHER", session, GENERATION, previous});
            } else if (generation == 1 && !preferred.empty( )) {
                sent = entry->write({"ADMIT", session, GENERATION, preferred});
            } else {
                sent = entry->write({"ADMIT", session, GENERATION});
            }
            const auto OFFER = sent ? entry->read( ) : std::nullopt;
            if (!OFFER || OFFER->size( ) < 2 || OFFER->front( ) != "TICKET") {
                continue;
            }
            const auto TICKET = parse_ticket(std::span(*OFFER).subspan(2));
            if (!TICKET) {
                continue;
            }
            auto       view  = dial(OFFER->at(1));
            const auto BOUND = view && view->write(present_ticket(*TICKET))
                                   ? view->read( )
                                   : std::nullopt;
            if (!BOUND || BOUND->front( ) != "BOUND") {
                view.reset( );
                previous = TICKET->serving_node_id.value;
                ++generation;
                return nullptr;
            }
            const std::scoped_lock LOCK(mutex);
            destination = TICKET->serving_node_id.value;
            for (const auto& source : desired) {
                static_cast<void>(view->write({"SUB", source}));
            }
            std::osyncstream(std::cout)
                << "Viewing through " << destination << '\n'
                << std::flush;
            socket = view.get( );
            return view;
        }
        return nullptr;
    }

    static void print(const Frame& frame) {
        const auto& verb = frame.front( );
        if (verb == "MESSAGE" && frame.size( ) == TEXT_FRAME_FIELDS) {
            std::osyncstream(std::cout)
                << frame.at(1) << ": " << frame.at(2) << '\n'
                << std::flush;
            return;
        }
        if (verb == "END" || verb == "PONG") {
            return;
        }
        std::osyncstream out(std::cout);
        out << '[' << verb;
        for (const auto& field : std::span(frame).subspan(1)) {
            out << ' ' << field;
        }
        out << "]\n" << std::flush;
    }

    void handle_frame(const Frame& frame, std::set<std::string>& subscribed) {
        if (delivery) {
            if (frame.size( ) == 2 && frame.front( ) == "SUBSCRIBED") {
                subscribed.insert(frame.at(1));
            } else if (frame.size( ) == 2 && frame.front( ) == "REVOKED") {
                subscribed.erase(frame.at(1));
            }
            delivery(frame);
            return;
        }
        if (frame.size( ) == 2 && frame.front( ) == "REVOKED") {
            const std::scoped_lock LOCK(mutex);
            desired.erase(frame.at(1));
        }
        print(frame);
    }

    [[nodiscard]] bool heartbeat(Channel&                     current,
                                 const std::set<std::string>& subscribed) {
        const std::scoped_lock LOCK(mutex);
        return current.write({"PING"}) &&
               (!delivery ||
                std::ranges::all_of(desired, [&](const auto& source) {
                    return subscribed.contains(source) ||
                           current.write({"SUB", source});
                }));
    }

    void follow(Channel& current, const std::stop_token& stop) {
        auto                  last_reply = Clock::now( );
        auto                  next_ping  = last_reply + HEARTBEAT;
        std::set<std::string> subscribed;
        while (!stop.stop_requested( ) && current.open( )) {
            if (const auto FRAME = current.read(POLL_INTERVAL)) {
                last_reply = Clock::now( );
                handle_frame(*FRAME, subscribed);
            }
            const auto NOW = Clock::now( );
            if (NOW - last_reply >= VIEW_TIMEOUT) {
                return;
            }
            if (NOW >= next_ping) {
                if (!heartbeat(current, subscribed)) {
                    return;
                }
                next_ping = NOW + HEARTBEAT;
            }
        }
    }

    void receive(const std::stop_token& stop) {
        std::uint64_t generation  = 1;
        auto          retry_until = Clock::now( ) + STARTUP_LIMIT;
        std::string   previous;
        while (!stop.stop_requested( )) {
            auto current = open(generation, previous);
            if (!current) {
                if (Clock::now( ) >= retry_until) {
                    ++generation;
                    previous.clear( );
                    retry_until = Clock::now( ) + STARTUP_LIMIT;
                }
                std::this_thread::sleep_for(RETRY_DELAY);
                continue;
            }
            follow(*current, stop);
            const std::scoped_lock LOCK(mutex);
            socket   = nullptr;
            previous = std::exchange(destination, "");
            ++generation;
            retry_until = Clock::now( ) + STARTUP_LIMIT;
        }
    }

    std::vector<std::string> ingress;
    std::string              preferred;
    std::string              session;
    std::mutex               mutex;
    std::set<std::string>    desired;
    Delivery                 delivery;
    std::string              destination;
    Channel*                 socket = nullptr;
    std::jthread             reader;
};

#ifdef PATCHBAY_CHAT_PRIVATE

void provision_private(std::span<char*> args) {
    const bool GATEWAY_ROSTER =
        args.size( ) > 2 && std::string_view(args[2]) == "--gateway-roster";
    if (GATEWAY_ROSTER) {
        args = args.subspan(1);
    }
    if (args.size( ) < 4) {
        throw std::invalid_argument(
            "usage: chat --provision [--gateway-roster] DIRECTORY DEVICES "
            "[ROOM-MEMBERS ...]");
    }
    const auto COUNT = parse_unsigned(args[3]);
    if (!COUNT || *COUNT < 2 || *COUNT > private_chat::MAX_MEMBERS) {
        throw std::invalid_argument("invalid device count");
    }
    std::vector<std::vector<unsigned int>> rooms;
    for (const char* const MEMBERS : args.subspan(4)) {
        auto& room = rooms.emplace_back( );
        for (const auto& field : ingress_addresses(MEMBERS)) {
            const auto MEMBER = parse_unsigned(field);
            if (!MEMBER || *MEMBER == 0 || *MEMBER > *COUNT) {
                throw std::invalid_argument("invalid room device number");
            }
            room.push_back(static_cast<unsigned int>(*MEMBER - 1));
        }
        std::ranges::sort(room);
    }
    ::umask(S_IRWXG | S_IRWXO);
    private_chat::provision(args[2], static_cast<unsigned int>(*COUNT), rooms,
                            GATEWAY_ROSTER);
}

[[nodiscard]] bool anonymous_slots(const std::stop_token&    stop,
                                   const privacy::TlsStream& stream,
                                   private_chat::Chat&       chat) {
    std::vector<unsigned char> bundle(chat.sources( ).size( ) *
                                      PRIVATE_SLOT_BYTES);
    auto                       next = Clock::now( );
    while (!stop.stop_requested( )) {
        const auto CELL = privacy::decode_cell(chat.slot( ));
        if (!CELL || !stream.write(*CELL, Clock::now( ) + IO_TIMEOUT) ||
            !stream.read(bundle, Clock::now( ) + IO_TIMEOUT)) {
            return stop.stop_requested( );
        }
        auto cells = std::span<const unsigned char>(bundle);
        for (const auto& alias : chat.sources( )) {
            const auto CELL_BYTES = cells.first<PRIVATE_SLOT_BYTES>( );
            chat.receive({"MESSAGE", alias, privacy::encode_cell(CELL_BYTES)});
            cells = cells.subspan<PRIVATE_SLOT_BYTES>( );
        }
        next += privacy::TICK;
        if (next + privacy::TICK < Clock::now( )) {
            next = Clock::now( );
        }
        std::this_thread::sleep_until(next);
    }
    return true;
}

void anonymous_input(
    private_chat::Chat& chat, const std::atomic<bool>& failed,
    const std::function<bool(std::string_view)>& command = { }) {
    std::array<char, MAX_MESSAGE_BYTES> buffer{ };
    std::string                         line;
    bool                                too_long = false;
    while (!failed) {
        if (!socket_ready(STDIN_FILENO, POLLIN,
                          Clock::now( ) + POLL_INTERVAL)) {
            continue;
        }
        const auto READ = ::read(STDIN_FILENO, buffer.data( ), buffer.size( ));
        if (READ <= 0) {
            if (READ < 0 && errno == EINTR) {
                continue;
            }
            if (READ == 0 && !too_long && !line.empty( ) && line != "/quit") {
                if (!command || !command(line)) {
                    chat.input(line);
                }
            }
            return;
        }
        for (const char BYTE :
             std::span(buffer).first(static_cast<std::size_t>(READ))) {
            if (BYTE == '\n') {
                if (line == "/quit" && !too_long) {
                    return;
                }
                if (too_long) {
                    std::osyncstream(std::cout)
                        << "Private message rejected by text limit.\n"
                        << std::flush;
                } else if (!line.empty( ) && (!command || !command(line))) {
                    chat.input(line);
                }
                line.clear( );
                too_long = false;
            } else if (line.size( ) < MAX_MESSAGE_BYTES) {
                line.push_back(BYTE);
            } else {
                too_long = true;
            }
        }
    }
}

void run_peer_hopping(std::span<char*> args) {
    enum Argument : std::uint8_t {
        PROGRAM,
        OPTION,
        ENTRIES,
        NAME,
        CA,
        WALLET,
        INVITE,
        ARGC
    };
    if (args.size( ) != ARGC) {
        throw std::invalid_argument(
            "usage: chat --anonymous ENTRIES PEER-NAME PEER-CA GRANTS INVITE");
    }
    privacy::ignore_sigpipe( );
    private_chat::initialize( );
    const auto ENTRIES_LIST = privacy::load_entries(args[ENTRIES]);
    const auto TLS          = privacy::tls_context(
        {.ca = args[CA], .certificate = nullptr, .key = nullptr}, false,
        privacy::PrivacyTransport::PEER_HOPPING);
    private_chat::Chat chat(private_chat::load_invite(args[INVITE]));
    auto wallet = privacy::load_wallet(args[WALLET], chat.sources( ).size( ));
    privacy::Hops              hops;
    const privacy::PeerSession SESSION{
        .entries       = ENTRIES_LIST,
        .context       = TLS,
        .name          = args[NAME],
        .chat          = chat,
        .hops          = hops,
        .serve_seconds = privacy::seconds_setting("CHAT_HOP_SECONDS", 60),
        .entry_seconds = privacy::seconds_setting("CHAT_ENTRY_HOP_SECONDS", 0)};
    const auto ENTRY =
        randombytes_uniform(static_cast<unsigned int>(ENTRIES_LIST.size( )));
    std::atomic<bool> failed = false;
    const auto        START  = [&](const std::stop_token&            stop,
                           std::vector<privacy::ClientGrant> grants,
                           privacy::Role                     role) {
        try {
            privacy::run_role(SESSION, stop, std::move(grants), role, ENTRY);
        } catch (const std::exception&) {
            if (!stop.stop_requested( )) {
                failed = true;
            }
        }
    };
    std::jthread publisher(START, std::move(wallet.publisher),
                           privacy::Role::PUBLISHER);
    std::jthread viewer(START, std::move(wallet.viewer), privacy::Role::VIEWER);
    std::osyncstream(std::cout) << "Peer hopping. Use /rooms, /room NUMBER, "
                                   "/dm DEVICE, /hop publisher, "
                                   "/hop viewer, /hop entry, or /quit.\n"
                                << std::flush;
    anonymous_input(chat, failed, [&hops](std::string_view line) {
        if (line == "/hop publisher") {
            ++hops.publisher;
        } else if (line == "/hop viewer") {
            ++hops.viewer;
        } else if (line == "/hop entry") {
            ++hops.entry;
        } else {
            return false;
        }
        return true;
    });
    publisher.request_stop( );
    viewer.request_stop( );
    publisher.join( );
    viewer.join( );
    if (failed) {
        throw std::runtime_error(
            "peer hopping could not keep the private session open");
    }
}

void run_anonymous(std::span<char*> args) {
    enum Argument : std::uint8_t {
        PROGRAM,
        OPTION,
        ENTRY,
        NAME,
        CA,
        CERTIFICATE_FILE,
        KEY_FILE,
        INVITE,
        ARGC
    };
    if (args.size( ) != ARGC) {
        throw std::invalid_argument(
            "usage: chat --anonymous ENTRY GATEWAY-NAME GATEWAY-CA DEVICE-CERT "
            "DEVICE-KEY INVITE");
    }
    privacy::ignore_sigpipe( );
    const auto TLS =
        privacy::tls_context({.ca          = args[CA],
                              .certificate = args[CERTIFICATE_FILE],
                              .key         = args[KEY_FILE]},
                             false);
    const auto ENTRY_SOCKET = dial(args[ENTRY]);
    if (!ENTRY_SOCKET) {
        throw std::runtime_error("could not connect to private entry");
    }
    const privacy::TlsStream STREAM(TLS, ENTRY_SOCKET->native_handle( ));
    if (!STREAM.connect(args[NAME])) {
        throw std::runtime_error("could not authenticate private gateway");
    }
    private_chat::Chat chat(private_chat::load_invite(args[INVITE]));
    const auto PROOF = privacy::prove_cohort(chat.source( ), chat.sources( ));
    std::array<unsigned char, privacy::READY.size( )> ready{ };
    if (!STREAM.write(PROOF, Clock::now( ) + IO_TIMEOUT) ||
        !STREAM.read(ready, Clock::now( ) + STARTUP_LIMIT + IO_TIMEOUT) ||
        ready != privacy::READY) {
        throw std::runtime_error("private gateway could not start the session");
    }
    std::atomic<bool> failed = false;
    std::jthread      network([&](const std::stop_token& stop) {
        try {
            failed = !anonymous_slots(stop, STREAM, chat);
        } catch (const std::exception&) {
            failed = !stop.stop_requested( );
        }
    });
    std::cout << "Private gateway connected. Use /rooms, /room NUMBER, /dm "
                 "DEVICE, or /quit.\n"
              << std::flush;
    anonymous_input(chat, failed);
    network.request_stop( );
    ENTRY_SOCKET->interrupt( );
    network.join( );
    if (failed) {
        throw std::runtime_error("private gateway disconnected");
    }
}

void publish_private_slots(const std::stop_token& stop, Channel& publisher,
                           private_chat::Chat& chat,
                           std::atomic<bool>&  failed) {
    auto next = Clock::now( );
    while (!stop.stop_requested( )) {
        try {
            if (!publisher.write({"MSG", chat.slot( )})) {
                throw std::runtime_error("publisher connection closed");
            }
        } catch (const std::exception&) {
            failed = true;
            std::osyncstream(std::cerr) << "Private publication stopped. "
                                           "Reprovision before restarting.\n";
            return;
        }
        next += private_chat::SLOT_INTERVAL;
        if (next < Clock::now( )) {
            // resume the schedule without emitting a catch-up burst.
            next = Clock::now( ) + private_chat::SLOT_INTERVAL;
        }
        std::this_thread::sleep_until(next);
    }
}

void run_private(std::span<char*> args) {
    constexpr std::size_t ORIGIN         = 2;
    constexpr std::size_t INGRESS        = 3;
    constexpr std::size_t INVITE         = 4;
    constexpr std::size_t PUBLISH_WORKER = 5;
    constexpr std::size_t VIEW_WORKER    = 6;
    if (args.size( ) <= INVITE || args.size( ) > VIEW_WORKER + 1) {
        throw std::invalid_argument(
            "usage: chat --private ORIGIN INGRESS INVITE [PUBLISH-WORKER] "
            "[VIEW-WORKER]");
    }
    private_chat::Chat chat(private_chat::load_invite(args[INVITE]));
    auto               entrances = ingress_addresses(args[INGRESS]);
    auto               publisher = publish(args[ORIGIN], chat.source( ));
    enroll(entrances, chat.source( ),
           args.size( ) > PUBLISH_WORKER ? args[PUBLISH_WORKER] : "");
    const Viewer VIEWER(
        std::move(entrances),
        args.size( ) > VIEW_WORKER ? args[VIEW_WORKER] : "",
        std::set(chat.sources( ).begin( ), chat.sources( ).end( )),
        [&chat](const Frame& frame) { chat.receive(frame); });
    std::atomic<bool> failed = false;
    std::jthread      sender([&](const std::stop_token& stop) {
        publish_private_slots(stop, *publisher, chat, failed);
    });
    std::osyncstream(std::cout)
        << "Private chat. Use /rooms, /room NUMBER, /dm DEVICE, or /quit.\n"
        << std::flush;
    for (std::string line; !failed && std::getline(std::cin, line);) {
        if (line == "/quit") {
            break;
        }
        if (!failed && !line.empty( )) {
            chat.input(line);
        }
    }
    sender.request_stop( );
    sender.join( );
    if (failed) {
        throw std::runtime_error("private publication failed");
    }
}

#endif

void run(std::span<char*> args) {
#ifdef PATCHBAY_CHAT_PRIVATE
    if (args.size( ) > 1 && std::string_view(args[1]) == "--provision") {
        provision_private(args);
        return;
    }
    if (args.size( ) > 1 && std::string_view(args[1]) == "--private") {
        run_private(args);
        return;
    }
    if (args.size( ) > 1 && std::string_view(args[1]) == "--anonymous") {
        // read deployment configuration before starting any session threads.
        // NOLINTNEXTLINE(concurrency-mt-unsafe)
        if (const char* const MODE = std::getenv("CHAT_PRIVACY_MODE")) {
            if (std::string_view(MODE) == "peer-hopping") {
                run_peer_hopping(args);
                return;
            }
#ifdef PATCHBAY_CHAT_MIX
            if (std::string_view(MODE) == "mixnet") {
                mix::run_terminal(args, [](auto& chat, const auto& failed) {
                    anonymous_input(chat, failed);
                });
                return;
            }
#endif
            if (std::string_view(MODE) != "split-proxy") {
                throw std::invalid_argument(
                    "unsupported CHAT_PRIVACY_MODE in this build");
            }
        }
        run_anonymous(args);
        return;
    }
#endif
    if (args.size( ) <= NAME_FIELD || args.size( ) > VIEW_WORKER_FIELD + 1 ||
        !name_is_valid(args[NAME_FIELD])) {
        throw std::invalid_argument(
            "usage: chat origin ingress[,fallback...] name [publish-worker] "
            "[view-worker]");
    }
    const auto NAME      = std::string_view(args[NAME_FIELD]);
    auto       entrances = ingress_addresses(args[2]);
    auto       publisher = publish(args[1], NAME);
    enroll(
        entrances, NAME,
        args.size( ) > PUBLISH_WORKER_FIELD ? args[PUBLISH_WORKER_FIELD] : "");
    Viewer viewer(std::move(entrances), args.size( ) > VIEW_WORKER_FIELD
                                            ? args[VIEW_WORKER_FIELD]
                                            : "");
    viewer.command("/help", "");
    for (std::string line; std::getline(std::cin, line);) {
        if (line == "/quit") {
            break;
        }
        if (line.starts_with('/')) {
            const auto SPACE   = line.find(' ');
            const auto COMMAND = std::string_view(line).substr(0, SPACE);
            const auto ARGUMENT =
                SPACE == std::string::npos
                    ? std::string_view{ }
                    : std::string_view(line).substr(SPACE + 1);
            viewer.command(COMMAND, ARGUMENT);
        } else if (message_is_valid(line)) {
            if (!publisher->write({"MSG", line})) {
                throw std::runtime_error("publisher connection closed");
            }
        } else if (!line.empty( )) {
            std::osyncstream(std::cout)
                << "A line must contain plain text under " << MAX_MESSAGE_BYTES
                << " bytes.\n";
        }
    }
}

}  // namespace
}  // namespace patchbay::chat

int main(int argc, char** argv) {
    try {
        patchbay::chat::run(std::span(argv, static_cast<std::size_t>(argc)));
    } catch (const std::exception& failure) {
        std::cerr << failure.what( ) << '\n';
        return 1;
    }
}
