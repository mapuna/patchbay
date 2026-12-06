/*
 * start one remote read per live relay key and copy each chunk once into
 * bounded local subscriber queues. serialize queue changes and wake readers
 * when data or a terminal state arrives. cancel after the last reader and
 * wait for outstanding reads when the pool stops.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include "peer_relay_pool.hpp"

#include <algorithm>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "peer_relay_wire.hpp"

namespace patchbay::transport {

struct PeerRelaySubscription::Queue {
    std::deque<std::shared_ptr<const std::string>> chunks;
    PeerRelaySubscriptionState state = PeerRelaySubscriptionState::RECEIVING;
};

struct PeerRelaySubscription::Feed {
    explicit Feed(std::size_t capacity) : limit(capacity) {}

    /* drop the queue of a stalled receiver and preserve the other readers. */
    [[nodiscard]] bool publish(std::string_view chunk) {
        if (chunk.size( ) > MAX_RELAY_CHUNK_BYTES) {
            return false;
        }
        const auto DATA = std::make_shared<const std::string>(chunk);
        const std::scoped_lock LOCK(mutex);
        std::erase_if(queues, [&](const std::shared_ptr<Queue>& queue) {
            if (queue->chunks.size( ) == limit) {
                queue->chunks.clear( );
                queue->state = PeerRelaySubscriptionState::OVERRUN;
                return true;
            }
            queue->chunks.push_back(DATA);
            return false;
        });
        if (queues.empty( )) {
            ended = true;
        }
        ready.notify_all( );
        return !queues.empty( ) && !stop.stop_requested( );
    }

    void finish(PeerRelaySubscriptionState outcome) {
        const std::scoped_lock LOCK(mutex);
        for (const auto& queue : queues) {
            queue->state = outcome;
        }
        queues.clear( );
        ended = true;
        ready.notify_all( );
    }

    std::mutex                          mutex;
    std::condition_variable             ready;
    std::vector<std::shared_ptr<Queue>> queues;
    std::stop_source                    stop;
    std::size_t                         limit;
    bool                                ended = false;
};

struct PeerRelayPool::State {
    struct Relay {
        PeerFeedKey                                  key;
        std::shared_ptr<PeerRelaySubscription::Feed> feed;
        std::jthread                                 task;
    };

    State(ReadRemote remote, std::size_t capacity)
        : read(std::move(remote)), limit(capacity) {}

    [[nodiscard]] std::jthread start(
        PeerFeedKey key, std::shared_ptr<PeerRelaySubscription::Feed> feed) {
        return std::jthread(
            [this, key = std::move(key), feed = std::move(feed)] {
                auto outcome = PeerRelaySubscriptionState::UNAVAILABLE;
                try {
                    const auto RESULT = read(
                        key,
                        [feed](std::string_view chunk) {
                            return feed->publish(chunk);
                        },
                        feed->stop.get_token( ));
                    if (RESULT == PeerRelayResult::ENDED) {
                        outcome = PeerRelaySubscriptionState::ENDED;
                    }
                } catch (...) {
                    feed->finish(outcome);
                    return;
                }
                feed->finish(outcome);
            });
    }

    ReadRemote                          read;
    std::size_t                         limit;
    std::mutex                          mutex;
    std::vector<std::unique_ptr<Relay>> relays;
};

PeerRelaySubscription::PeerRelaySubscription(
    std::shared_ptr<Feed> shared_feed, std::shared_ptr<Queue> subscription)
    : feed(std::move(shared_feed)), queue(std::move(subscription)) {}

PeerRelaySubscription::~PeerRelaySubscription( ) { close( ); }

PeerRelayRead PeerRelaySubscription::read(
    std::chrono::steady_clock::duration wait) {
    std::unique_lock lock(feed->mutex);
    static_cast<void>(feed->ready.wait_for(lock, wait, [this] {
        return !queue->chunks.empty( ) ||
               queue->state != PeerRelaySubscriptionState::RECEIVING;
    }));
    PeerRelayRead result{.state = queue->state};
    if (!queue->chunks.empty( )) {
        result.chunk = std::move(queue->chunks.front( ));
        queue->chunks.pop_front( );
    }
    return result;
}

void PeerRelaySubscription::close( ) {
    bool last = false;
    {
        const std::scoped_lock LOCK(feed->mutex);
        queue->state = PeerRelaySubscriptionState::CLOSED;
        queue->chunks.clear( );
        const auto REMOVED = std::erase(feed->queues, queue);
        last               = REMOVED != 0 && feed->queues.empty( );
        if (last) {
            // prevent a new subscriber from reusing a read about to stop.
            feed->ended = true;
        }
        feed->ready.notify_all( );
    }
    if (last) {
        feed->stop.request_stop( );
    }
}

PeerRelayPool::PeerRelayPool(ReadRemote read_remote, std::size_t queue_chunks)
    : state(std::make_unique<State>(std::move(read_remote), queue_chunks)) {
    if (!state->read || queue_chunks == 0) {
        throw std::invalid_argument("invalid peer relay pool configuration");
    }
}

PeerRelayPool::~PeerRelayPool( ) {
    for (const auto& relay : state->relays) {
        relay->feed->stop.request_stop( );
    }
    state->relays.clear( );
}

std::unique_ptr<PeerRelaySubscription> PeerRelayPool::attach(
    const std::shared_ptr<PeerRelaySubscription::Feed>& feed) {
    const auto QUEUE        = std::make_shared<PeerRelaySubscription::Queue>( );
    auto       subscription = std::unique_ptr<PeerRelaySubscription>(
        new PeerRelaySubscription(feed, QUEUE));
    const std::scoped_lock LOCK(feed->mutex);
    if (feed->ended) {
        return { };
    }
    feed->queues.push_back(QUEUE);
    return subscription;
}

std::unique_ptr<PeerRelaySubscription> PeerRelayPool::subscribe(
    const PeerFeedKey& key) {
    const std::scoped_lock LOCK(state->mutex);

    std::erase_if(state->relays,
                  [](const std::unique_ptr<State::Relay>& relay) {
                      const std::scoped_lock FEED_LOCK(relay->feed->mutex);
                      return relay->feed->ended;
                  });
    for (const auto& relay : state->relays) {
        if (relay->key == key) {
            if (auto subscription = attach(relay->feed)) {
                return subscription;
            }
        }
    }

    auto relay  = std::make_unique<State::Relay>( );
    relay->key  = key;
    relay->feed = std::make_shared<PeerRelaySubscription::Feed>(state->limit);
    auto subscription = attach(relay->feed);
    state->relays.push_back(std::move(relay));
    try {
        auto& pending = *state->relays.back( );
        pending.task  = state->start(key, pending.feed);
    } catch (...) {
        state->relays.pop_back( );
        throw;
    }
    return subscription;
}

}  // namespace patchbay::transport
