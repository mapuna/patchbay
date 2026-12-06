/*
 * run the text terminal client. keep the publisher socket separate from
 * the viewer socket, follow admission tickets to the chosen worker, and
 * restore the desired subscriptions after a viewer reconnects.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <iomanip>
#include <iostream>
#include <random>
#include <set>
#include <sstream>
#include <syncstream>
#include <thread>
#include <utility>

#include "chat_socket.hpp"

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
    Viewer(std::vector<std::string> entrances, std::string first_destination)
        : ingress(std::move(entrances)),
          preferred(std::move(first_destination)),
          session(viewer_id( )),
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

    void follow(Channel& current, const std::stop_token& stop) {
        auto last_reply = Clock::now( );
        auto next_ping  = last_reply + HEARTBEAT;
        while (!stop.stop_requested( ) && current.open( )) {
            if (const auto FRAME = current.read(POLL_INTERVAL)) {
                last_reply = Clock::now( );
                if (FRAME->size( ) == 2 && FRAME->front( ) == "REVOKED") {
                    const std::scoped_lock LOCK(mutex);
                    desired.erase(FRAME->at(1));
                }
                print(*FRAME);
            }
            const auto NOW = Clock::now( );
            if (NOW - last_reply >= VIEW_TIMEOUT) {
                return;
            }
            if (NOW >= next_ping) {
                const std::scoped_lock LOCK(mutex);
                if (!current.write({"PING"})) {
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
    std::string              destination;
    Channel*                 socket = nullptr;
    std::jthread             reader;
};

void run(std::span<char*> args) {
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
