/*
 * choose the transport's next action for one peer relay from demand and the
 * observed state. open a closed relay when clients need it, or close an open
 * relay when the last client leaves. if an operation is unfinished or its
 * outcome is unknown, inspect before issuing another open or close.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_PEER_RELAY_ACTION_HPP
#define PATCHBAY_PEER_RELAY_ACTION_HPP

#include <cstdint>

#include "peer_feed_interest.hpp"

namespace patchbay {

enum class PeerRelayState : std::uint8_t {
    CLOSED,
    OPENING,
    OPEN,
    CLOSING,
    OUTCOME_UNKNOWN,
};

enum class PeerRelayAction : std::uint8_t {
    NONE,
    OPEN,
    CLOSE,
    INSPECT,
};

/*
 * use the observed state of the same relay. check an unfinished operation
 * before issuing another open or close for that relay.
 */
[[nodiscard]] inline PeerRelayAction choose_peer_relay_action(
    const PeerFeedInterest& interest, PeerRelayState state) {
    switch (state) {
        case PeerRelayState::CLOSED:
            return interest.is_needed( ) ? PeerRelayAction::OPEN
                                         : PeerRelayAction::NONE;
        case PeerRelayState::OPEN:
            return interest.is_needed( ) ? PeerRelayAction::NONE
                                         : PeerRelayAction::CLOSE;
        case PeerRelayState::OPENING:
        case PeerRelayState::CLOSING:
        case PeerRelayState::OUTCOME_UNKNOWN:
            return PeerRelayAction::INSPECT;
    }
    return PeerRelayAction::INSPECT;
}

}  // namespace patchbay

#endif
