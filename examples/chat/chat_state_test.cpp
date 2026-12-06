/*
 * exercise the chat host's bounded queue with a fast reader and a stalled
 * reader. also round-trip the exact viewer ticket and reject a frame that
 * contains a field separator or terminal control character.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <stdexcept>

#include "chat_feed.hpp"
#include "chat_wire.hpp"

namespace {

using namespace patchbay;
using namespace patchbay::chat;

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void test_isolated_readers( ) {
    constexpr unsigned int BURST = 96;
    Feed                   feed;
    auto                   fast = feed.cursor( );
    auto                   slow = feed.cursor( );
    for (unsigned int index = 0; index < BURST; ++index) {
        const auto MESSAGE = std::to_string(index);
        feed.publish(MESSAGE);
        const auto INSTANT =
            feed.read(fast, std::chrono::steady_clock::duration::zero( ));
        require(INSTANT.data && *INSTANT.data == MESSAGE,
                "fast viewer missed a frame");
    }
    require(
        feed.read(slow, std::chrono::steady_clock::duration::zero( )).status ==
            Feed::Status::OVERRUN,
        "slow viewer did not overrun");
    feed.publish("after overrun");
    const auto NEXT =
        feed.read(fast, std::chrono::steady_clock::duration::zero( ));
    require(NEXT.data && *NEXT.data == "after overrun",
            "slow viewer interrupted the fast viewer");
    feed.close( );
    require(
        feed.read(fast, std::chrono::steady_clock::duration::zero( )).status ==
            Feed::Status::CLOSED,
        "feed returned data after close");
}

void test_ticket( ) {
    const SessionAdmissionTicket ORIGINAL{
        .connection          = {.session_id = {.value = "alice-view"},
                                .generation = {.value = 2}},
        .serving_node_id     = {.value = "beta"},
        .serving_incarnation = {.value = "initial"},
        .reservation_id      = "reservation-id",
        .cluster_id          = "chat-peer"};
    auto frame = present_ticket(ORIGINAL);
    frame.pop_back( );
    const auto BIND = decode_frame(frame);
    require(BIND && parse_ticket(std::span(*BIND).subspan(1)) == ORIGINAL,
            "ticket changed during delivery");
    require(!message_is_valid("false	field") && !message_is_valid("\x1b[2J"),
            "terminal control text passed validation");
}

}  // namespace

int main( ) {
    test_isolated_readers( );
    test_ticket( );
}
