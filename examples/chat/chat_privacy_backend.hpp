/*
 * keep a gateway's private publisher and viewer on the internal network.
 * consume placement tickets locally and restore the complete roster of
 * subscriptions when the serving worker disappears.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_PRIVACY_BACKEND_HPP
#define PATCHBAY_EXAMPLE_CHAT_PRIVACY_BACKEND_HPP

#include <set>
#include <thread>

#include "chat_privacy_protocol.hpp"
#include "chat_socket.hpp"

namespace patchbay::chat::privacy {

inline constexpr auto RETRY_DELAY   = std::chrono::milliseconds(200);
inline constexpr auto STARTUP_LIMIT = std::chrono::seconds(15);
inline constexpr auto HEARTBEAT     = std::chrono::seconds(1);
inline constexpr auto VIEW_TIMEOUT  = std::chrono::seconds(5);

[[nodiscard]] inline std::string gateway_viewer_id( ) {
    std::array<unsigned char, ALIAS_BYTES / 2> bytes{ };
    std::array<char, ALIAS_BYTES + 1>          name{ };
    randombytes_buf(bytes.data( ), bytes.size( ));
    sodium_bin2hex(name.data( ), name.size( ), bytes.data( ), bytes.size( ));
    return {name.data( ), ALIAS_BYTES};
}

class Backend {
public:
    Backend(std::string origin, std::string_view workers,
            std::string preferred = { })
        : origin(std::move(origin)), preferred(std::move(preferred)) {
        static_cast<void>(parse_tcp_endpoint(this->origin));
        for (;;) {
            const auto NEXT    = workers.find(',');
            const auto ADDRESS = workers.substr(0, NEXT);
            static_cast<void>(parse_tcp_endpoint(ADDRESS));
            entrances.emplace_back(ADDRESS);
            if (NEXT == std::string_view::npos) {
                break;
            }
            workers.remove_prefix(NEXT + 1);
        }
    }

    [[nodiscard]] std::unique_ptr<Channel> publisher(
        std::string_view alias) const {
        auto source = dial(origin);
        if (!source || !source->write({"PUBLISH", alias})) {
            return nullptr;
        }
        const auto REPLY = source->read( );
        if (!REPLY || REPLY->size( ) != 2 || REPLY->front( ) != "PUBLISHING" ||
            REPLY->back( ) != alias) {
            return nullptr;
        }
        const auto UNTIL = Clock::now( ) + STARTUP_LIMIT;
        while (Clock::now( ) < UNTIL) {
            for (const auto& address : entrances) {
                auto worker = dial(address);
                if (!worker) {
                    continue;
                }
                const bool REGISTERED =
                    preferred.empty( )
                        ? worker->write({"REGISTER", alias})
                        : worker->write({"REGISTER", alias, preferred});
                const auto OWNER = REGISTERED ? worker->read( ) : std::nullopt;
                if (owns(OWNER, alias)) {
                    return source;
                }
                if (OWNER && OWNER->front( ) == "OWNER" &&
                    !preferred.empty( )) {
                    auto mover = dial(address);
                    if (mover && mover->write({"MOVE", alias, preferred}) &&
                        owns(mover->read( ), alias)) {
                        return source;
                    }
                }
            }
            std::this_thread::sleep_for(RETRY_DELAY);
        }
        return nullptr;
    }

    [[nodiscard]] bool spend(std::string_view digest) const {
        for (const auto& address : entrances) {
            auto worker = dial(address);
            if (worker && worker->write({"SPEND", digest})) {
                const auto REPLY = worker->read( );
                if (REPLY && REPLY->size( ) == 1) {
                    return REPLY->front( ) == "SPENT";
                }
            }
        }
        return false;
    }

    template <typename Delivery>
    void follow(const std::stop_token&          stop,
                const std::vector<std::string>& aliases,
                const Delivery&                 deliver) const {
        const auto    SESSION    = gateway_viewer_id( );
        std::uint64_t generation = 1;
        std::string   previous;
        auto          retry_until = Clock::now( ) + STARTUP_LIMIT;
        while (!stop.stop_requested( )) {
            auto view = admit(SESSION, generation, previous);
            if (view) {
                read_view(*view, stop, aliases, deliver);
                ++generation;
                retry_until = Clock::now( ) + STARTUP_LIMIT;
            } else if (Clock::now( ) >= retry_until) {
                previous.clear( );
                ++generation;
                retry_until = Clock::now( ) + STARTUP_LIMIT;
            }
            if (!stop.stop_requested( )) {
                std::this_thread::sleep_for(RETRY_DELAY);
            }
        }
    }

private:
    [[nodiscard]] bool owns(const std::optional<Frame>& owner,
                            std::string_view            alias) const {
        constexpr std::size_t OWNER_FIELDS = 3;
        return owner && owner->size( ) == OWNER_FIELDS &&
               owner->front( ) == "OWNER" && owner->at(1) == alias &&
               (preferred.empty( ) || owner->back( ) == preferred);
    }

    [[nodiscard]] std::unique_ptr<Channel> admit(std::string_view session,
                                                 std::uint64_t&   generation,
                                                 std::string& previous) const {
        const auto GENERATION = std::to_string(generation);
        for (const auto& address : entrances) {
            auto worker = dial(address);
            if (!worker) {
                continue;
            }
            const bool SENT =
                !preferred.empty( )
                    ? worker->write({"ADMIT", session, GENERATION, preferred})
                : previous.empty( )
                    ? worker->write({"ADMIT", session, GENERATION})
                    : worker->write(
                          {"ADMIT_OTHER", session, GENERATION, previous});
            const auto OFFER = SENT ? worker->read( ) : std::nullopt;
            if (!OFFER || OFFER->size( ) != 2 + TICKET_FIELD_COUNT ||
                OFFER->front( ) != "TICKET") {
                continue;
            }
            const auto  TICKET = parse_ticket(std::span(*OFFER).subspan(2));
            const auto& address_in_ticket = OFFER->at(1);
            if (!TICKET || TICKET->connection.session_id.value != session ||
                TICKET->connection.generation.value != generation ||
                std::ranges::find(entrances, address_in_ticket) ==
                    entrances.end( )) {
                continue;
            }
            previous         = TICKET->serving_node_id.value;
            auto       view  = dial(address_in_ticket);
            const auto BOUND = view && view->write(present_ticket(*TICKET))
                                   ? view->read( )
                                   : std::nullopt;
            constexpr std::size_t BOUND_FIELDS = 3;
            if (BOUND && BOUND->size( ) == BOUND_FIELDS &&
                BOUND->front( ) == "BOUND" && BOUND->at(1) == previous &&
                BOUND->back( ) == TICKET->serving_incarnation.value) {
                return view;
            }
            ++generation;
            return nullptr;
        }
        return nullptr;
    }

    [[nodiscard]] static bool subscribe(
        Channel& view, const std::vector<std::string>& aliases,
        const std::set<std::string>& subscribed) {
        return std::ranges::all_of(aliases, [&](const auto& alias) {
            return subscribed.contains(alias) || view.write({"SUB", alias});
        });
    }

    template <typename Delivery>
    static void read_view(Channel& view, const std::stop_token& stop,
                          const std::vector<std::string>& aliases,
                          const Delivery&                 deliver) {
        std::set<std::string> subscribed;
        if (!subscribe(view, aliases, subscribed)) {
            return;
        }
        auto latest = Clock::now( );
        auto ping   = latest + HEARTBEAT;
        while (!stop.stop_requested( ) && view.open( )) {
            if (const auto FRAME = view.read(POLL_INTERVAL)) {
                latest = Clock::now( );
                if (FRAME->size( ) == 2 && FRAME->front( ) == "SUBSCRIBED" &&
                    std::ranges::find(aliases, FRAME->at(1)) !=
                        aliases.end( )) {
                    subscribed.insert(FRAME->at(1));
                } else if (FRAME->size( ) == 2 &&
                           FRAME->front( ) == "REVOKED") {
                    subscribed.erase(FRAME->at(1));
                } else {
                    deliver(*FRAME);
                }
            }
            const auto NOW = Clock::now( );
            if (NOW - latest >= VIEW_TIMEOUT) {
                return;
            }
            if (NOW >= ping) {
                if (!view.write({"PING"}) ||
                    !subscribe(view, aliases, subscribed)) {
                    return;
                }
                ping = NOW + HEARTBEAT;
            }
        }
    }

    std::string              origin;
    std::string              preferred;
    std::vector<std::string> entrances;
};

}  // namespace patchbay::chat::privacy

#endif
