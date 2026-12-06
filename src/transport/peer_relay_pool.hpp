/*
 * share one receiving relay among local subscriptions with the same key.
 * give each subscription a bounded queue so a stalled consumer loses its
 * own delivery while the other consumers continue. release the remote read
 * when the last subscription closes or overruns its queue.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_RELAY_POOL_HPP
#define PATCHBAY_TRANSPORT_PEER_RELAY_POOL_HPP

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <stop_token>
#include <string>

#include "peer_relay_io.hpp"

namespace patchbay::transport {

enum class PeerRelaySubscriptionState : std::uint8_t {
    RECEIVING,
    ENDED,
    UNAVAILABLE,
    OVERRUN,
    CLOSED,
};

struct PeerRelayRead {
    std::shared_ptr<const std::string> chunk;
    PeerRelaySubscriptionState state = PeerRelaySubscriptionState::RECEIVING;
};

class PeerRelayPool;

/* hold one receiving interest until close or destruction. */
class PeerRelaySubscription {
public:
    PeerRelaySubscription(const PeerRelaySubscription&)            = delete;
    PeerRelaySubscription& operator=(const PeerRelaySubscription&) = delete;
    PeerRelaySubscription(PeerRelaySubscription&&)                 = delete;
    PeerRelaySubscription& operator=(PeerRelaySubscription&&)      = delete;
    ~PeerRelaySubscription( );

    [[nodiscard]] PeerRelayRead read(std::chrono::steady_clock::duration wait);
    void                        close( );

private:
    friend class PeerRelayPool;
    struct Feed;
    struct Queue;
    PeerRelaySubscription(std::shared_ptr<Feed>  shared_feed,
                          std::shared_ptr<Queue> subscription);

    std::shared_ptr<Feed>  feed;
    std::shared_ptr<Queue> queue;
};

/*
 * provide a remote read that returns on cancellation. its callback borrows
 * the chunk only for the duration of that callback. the pool copies the
 * chunk once for all subscribers.
 */
class PeerRelayPool {
public:
    using ReadRemote = std::function<PeerRelayResult(
        const PeerFeedKey&, const PeerRelaySink&, std::stop_token)>;

    PeerRelayPool(ReadRemote read_remote, std::size_t queue_chunks);
    PeerRelayPool(const PeerRelayPool&)            = delete;
    PeerRelayPool& operator=(const PeerRelayPool&) = delete;
    PeerRelayPool(PeerRelayPool&&)                 = delete;
    PeerRelayPool& operator=(PeerRelayPool&&)      = delete;
    ~PeerRelayPool( );

    [[nodiscard]] std::unique_ptr<PeerRelaySubscription> subscribe(
        const PeerFeedKey& key);

private:
    [[nodiscard]] static std::unique_ptr<PeerRelaySubscription> attach(
        const std::shared_ptr<PeerRelaySubscription::Feed>& feed);
    struct State;
    std::unique_ptr<State> state;
};

}  // namespace patchbay::transport

#endif
