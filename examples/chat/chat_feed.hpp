/*
 * keep a bounded history of opaque chat frames for the origin and the
 * local source adapter. independent read cursors let a slow reader lose
 * its own delivery while faster readers continue at the same stream.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_FEED_HPP
#define PATCHBAY_EXAMPLE_CHAT_FEED_HPP

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

namespace patchbay::chat {

class Feed {
public:
    enum class Status : std::uint8_t { WAITING, RECEIVED, OVERRUN, CLOSED };

    struct Read {
        Status                             status;
        std::shared_ptr<const std::string> data = nullptr;
    };

    [[nodiscard]] std::uint64_t cursor( ) const {
        const std::scoped_lock LOCK(mutex);
        return tail;
    }

    void publish(std::string frame) {
        auto entry = std::make_shared<const std::string>(std::move(frame));
        const std::scoped_lock LOCK(mutex);
        if (closed) {
            return;
        }
        frames.push_back(std::move(entry));
        ++tail;
        if (frames.size( ) > MAX_QUEUED_FRAMES) {
            frames.pop_front( );
        }
        ready.notify_all( );
    }

    [[nodiscard]] Read read(std::uint64_t&                      cursor,
                            std::chrono::steady_clock::duration wait) {
        std::unique_lock lock(mutex);
        if (!ready.wait_for(lock, wait,
                            [&] { return closed || cursor < tail; })) {
            return {.status = Status::WAITING};
        }
        if (closed) {
            return {.status = Status::CLOSED};
        }
        const auto HEAD = tail - frames.size( );
        if (cursor < HEAD) {
            return {.status = Status::OVERRUN};
        }
        return {.status = Status::RECEIVED,
                .data   = frames.at(static_cast<std::size_t>(cursor++ - HEAD))};
    }

    [[nodiscard]] bool live( ) const {
        const std::scoped_lock LOCK(mutex);
        return !closed;
    }

    void close( ) {
        const std::scoped_lock LOCK(mutex);
        closed = true;
        frames.clear( );
        ready.notify_all( );
    }

private:
    static constexpr std::size_t                   MAX_QUEUED_FRAMES = 64;
    mutable std::mutex                             mutex;
    std::condition_variable                        ready;
    std::deque<std::shared_ptr<const std::string>> frames;
    std::uint64_t                                  tail   = 0;
    bool                                           closed = false;
};

}  // namespace patchbay::chat

#endif
