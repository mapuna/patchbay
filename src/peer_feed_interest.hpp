/*
 * track whether one receiving process still needs a shared peer relay.
 * apply a complete subscriber list when its relay, source, and representation
 * match and its revision is newer than any already applied. report when the
 * list becomes empty or gains its first subscriber. keep the latest revision
 * after demand ends so a delayed list cannot bring it back.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_PEER_FEED_INTEREST_HPP
#define PATCHBAY_PEER_FEED_INTEREST_HPP

#include <algorithm>
#include <cstdint>
#include <optional>
#include <patchbay/subscription.hpp>
#include <span>
#include <utility>

#include "peer_feed_key.hpp"

namespace patchbay {

enum class PeerFeedInterestResult : std::uint8_t {
    BECAME_NEEDED,
    NO_LONGER_NEEDED,
    UNCHANGED,
    STALE_REVISION,
    WRONG_FEED,
    MISMATCHED_SUBSCRIPTION,
};

/*
 * one relay can serve several clients on this process. track whether any
 * clients still need it so the relay can close after the last departure.
 * keep the last revision while the feed is idle so a delayed subscriber
 * list cannot bring it back.
 */
class PeerFeedInterest {
public:
    explicit PeerFeedInterest(PeerFeedKey key) : feed_key(std::move(key)) {}

    /* apply a complete snapshot of the feed's authorized subscribers. */
    [[nodiscard]] PeerFeedInterestResult apply_snapshot(
        const PeerFeedKey& key, std::uint64_t revision,
        std::span<const Subscription> subscribers) {
        if (key != feed_key) {
            return PeerFeedInterestResult::WRONG_FEED;
        }
        if (last_revision.has_value( ) && revision <= *last_revision) {
            return PeerFeedInterestResult::STALE_REVISION;
        }
        if (!std::ranges::all_of(
                subscribers, [this](const Subscription& subscription) {
                    return subscription.source_id ==
                               feed_key.stream.assignment.source_id &&
                           subscription.representation_key ==
                               feed_key.representation_key;
                })) {
            return PeerFeedInterestResult::MISMATCHED_SUBSCRIPTION;
        }

        const bool HAS_SUBSCRIBERS = !subscribers.empty( );
        last_revision              = revision;
        if (needed == HAS_SUBSCRIBERS) {
            return PeerFeedInterestResult::UNCHANGED;
        }

        needed = HAS_SUBSCRIBERS;
        return needed ? PeerFeedInterestResult::BECAME_NEEDED
                      : PeerFeedInterestResult::NO_LONGER_NEEDED;
    }

    [[nodiscard]] bool is_needed( ) const { return needed; }

private:
    PeerFeedKey                  feed_key;
    std::optional<std::uint64_t> last_revision;
    bool                         needed = false;
};

}  // namespace patchbay

#endif
