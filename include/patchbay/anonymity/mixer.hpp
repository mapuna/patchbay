/*
 * schedule fixed-size, opaque cells for an optional anonymity transport.
 * mix eligible cells by independently sampled deadlines, and expose a
 * separate clock for traffic with an empty queue as well as real data.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_ANONYMITY_MIXER_HPP
#define PATCHBAY_ANONYMITY_MIXER_HPP

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

namespace patchbay::anonymity {

using Clock                             = std::chrono::steady_clock;
inline constexpr std::size_t CELL_BYTES = 8192;
using Cell                              = std::array<std::byte, CELL_BYTES>;

struct OutboundCell {
    std::uint32_t next_hop;
    Cell          bytes;
};

struct MixOptions {
    std::size_t               capacity;
    std::chrono::milliseconds mean_delay;
};

enum class MixAdmission : std::uint8_t { QUEUED, FULL, NO_DEADLINE };

/* the caller serializes access and supplies a monotonic clock. */
class MixQueue {
public:
    explicit MixQueue(MixOptions options);
    MixQueue(const MixQueue&)            = delete;
    MixQueue& operator=(const MixQueue&) = delete;
    MixQueue(MixQueue&&)                 = delete;
    MixQueue& operator=(MixQueue&&)      = delete;
    ~MixQueue( )                         = default;

    [[nodiscard]] MixAdmission                enqueue(const OutboundCell& cell,
                                                      Clock::time_point   now);
    [[nodiscard]] std::optional<OutboundCell> pop_ready(Clock::time_point now);
    [[nodiscard]] std::optional<Clock::time_point> next_deadline( ) const;
    [[nodiscard]] std::size_t                      size( ) const;

private:
    struct ScheduledCell {
        Clock::time_point deadline;
        std::uint64_t     tie_breaker{ };
        std::size_t       index{ };
    };

    static bool later(const ScheduledCell& left, const ScheduledCell& right);

    MixOptions                 options;
    std::vector<ScheduledCell> pending;
    std::vector<OutboundCell>  cells;
    std::vector<std::size_t>   free_cells;
};

/* consume one opportunity and sample the next from the actual wake-up time. */
class SendPacer {
public:
    SendPacer(std::chrono::milliseconds mean_interval, Clock::time_point now);

    [[nodiscard]] bool                             take(Clock::time_point now);
    [[nodiscard]] std::optional<Clock::time_point> next_deadline( ) const;

private:
    std::chrono::milliseconds        mean_interval;
    std::optional<Clock::time_point> deadline;
};

}  // namespace patchbay::anonymity

#endif
