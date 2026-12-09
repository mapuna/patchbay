/*
 * run the example's publisher endpoint outside the patchbay workers. keep
 * one active follow connection per named publisher and record its exact
 * attempt id until the connection closes. let workers inspect retirement
 * before assigning another owner.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <atomic>
#include <iostream>
#include <map>
#include <set>
#include <span>
#include <syncstream>

#include "chat_feed.hpp"
#include "chat_socket.hpp"

namespace patchbay::chat {
namespace {

class Origin {
public:
    void handle(Channel& peer) {
        constexpr std::size_t ATTEMPT_FIELDS = 3;
        const auto            FIRST          = peer.read( );
        if (!FIRST || FIRST->size( ) < 2 || !name_is_valid(FIRST->at(1))) {
            return;
        }
        const auto& verb = FIRST->front( );
        const auto& name = FIRST->at(1);
        if (verb == "PUBLISH" && FIRST->size( ) == 2) {
            publish(peer, name);
        } else if (verb == "PRESENCE" && FIRST->size( ) == 2) {
            const auto PRESENT = presence(name);
            static_cast<void>(peer.write({PRESENT ? "PRESENT" : "ABSENT"}));
        } else if (FIRST->size( ) == ATTEMPT_FIELDS &&
                   name_is_valid(FIRST->at(2))) {
            const auto& attempt = FIRST->at(2);
            if (verb == "FOLLOW") {
                follow(peer, name, attempt);
            } else if (verb == "STATUS" || verb == "RETIRE") {
                status(peer, name, attempt, verb == "RETIRE");
            }
        }
    }

private:
    [[nodiscard]] bool presence(const std::string& name) {
        const std::scoped_lock LOCK(mutex);
        const auto             FOUND = publishers.find(name);
        return FOUND != publishers.end( ) && FOUND->second.feed &&
               FOUND->second.feed->live( );
    }

    struct Follower {
        explicit Follower(std::string id) : attempt(std::move(id)) {}
        std::string       attempt;
        std::atomic<bool> retiring{false};
    };
    struct Publisher {
        std::shared_ptr<Feed>     feed;
        std::shared_ptr<Follower> follower;
        std::set<std::string>     retired;
    };

    void publish(Channel& peer, const std::string& name) {
        const auto FEED = std::make_shared<Feed>( );
        {
            const std::scoped_lock LOCK(mutex);
            auto&                  source = publishers[name];
            if (source.feed && source.feed->live( )) {
                static_cast<void>(
                    peer.write({"ERROR", "publisher already connected"}));
                return;
            }
            source.feed = FEED;
        }
        const auto CLOSE = [](Feed* feed) { feed->close( ); };
        const std::unique_ptr<Feed, decltype(CLOSE)> LIVE(FEED.get( ), CLOSE);
        if (!peer.write({"PUBLISHING", name})) {
            return;
        }
        while (peer.open( )) {
            const auto MESSAGE = peer.read(POLL_INTERVAL);
            if (MESSAGE && MESSAGE->size( ) == 2 &&
                MESSAGE->front( ) == "MSG" &&
                (message_is_valid(MESSAGE->at(1)) ||
                 private_slot_is_valid(MESSAGE->at(1)))) {
                FEED->publish(encode_frame({"MESSAGE", name, MESSAGE->at(1)}));
            } else if (MESSAGE) {
                static_cast<void>(
                    peer.write({"ERROR", "expected a text message"}));
            }
        }
    }

    [[nodiscard]] std::shared_ptr<Feed> open(
        const std::string& name, const std::shared_ptr<Follower>& follower) {
        const std::scoped_lock LOCK(mutex);
        auto&                  source = publishers[name];
        if (!source.feed || !source.feed->live( ) || source.follower ||
            source.retired.contains(follower->attempt)) {
            return nullptr;
        }
        source.follower = follower;
        return source.feed;
    }

    void close(const std::string& name, Follower& follower) {
        const std::scoped_lock LOCK(mutex);
        auto&                  source = publishers.at(name);
        source.retired.insert(follower.attempt);
        source.follower.reset( );
        std::osyncstream(std::cout)
            << "CLOSED " << name << ' ' << follower.attempt << '\n'
            << std::flush;
    }

    void follow(Channel& peer, const std::string& name,
                const std::string& attempt) {
        const auto FOLLOWER = std::make_shared<Follower>(attempt);
        const auto FEED     = open(name, FOLLOWER);
        if (!FEED) {
            static_cast<void>(peer.write({"UNAVAILABLE"}));
            return;
        }
        const auto CLOSE = [this, &name](Follower* follower) {
            close(name, *follower);
        };
        const std::unique_ptr<Follower, decltype(CLOSE)> LIVE(FOLLOWER.get( ),
                                                              CLOSE);
        auto cursor = FEED->cursor( );
        std::osyncstream(std::cout) << "OPEN " << name << ' ' << attempt << '\n'
                                    << std::flush;
        if (!peer.write({"FOLLOWING", attempt})) {
            return;
        }
        while (!FOLLOWER->retiring && peer.open( ) &&
               !peer.read(Clock::duration::zero( ))) {
            if (!peer.open( )) {
                break;
            }
            const auto RESULT = FEED->read(cursor, POLL_INTERVAL);
            if (RESULT.status == Feed::Status::WAITING) {
                continue;
            }
            if (!RESULT.data || FOLLOWER->retiring ||
                !peer.write(*RESULT.data)) {
                break;
            }
        }
    }

    void status(Channel& peer, const std::string& name,
                const std::string& attempt, bool retire) {
        std::string_view answer = "INACTIVE";
        {
            const std::scoped_lock LOCK(mutex);
            auto&                  source = publishers[name];
            if (source.follower && source.follower->attempt == attempt) {
                if (retire) {
                    source.follower->retiring = true;
                }
                answer = source.follower->retiring ? "RETIRING" : "ACTIVE";
            } else if (retire) {
                source.retired.insert(attempt);
            }
        }
        static_cast<void>(peer.write({answer, attempt}));
    }

    std::mutex                       mutex;
    std::map<std::string, Publisher> publishers;
};

}  // namespace
}  // namespace patchbay::chat

int main(int argc, char** argv) {
    using namespace patchbay::chat;
    const std::span ARGS(argv, static_cast<std::size_t>(argc));
    try {
        if (ARGS.size( ) != 2) {
            throw std::invalid_argument(
                "usage: chat-origin host:port (use [ipv6]:port for a literal)");
        }
        Origin origin;
        serve(ARGS[1], [&origin](Channel& peer) { origin.handle(peer); });
    } catch (const std::exception& failure) {
        std::cerr << failure.what( ) << '\n';
        return 1;
    }
}
