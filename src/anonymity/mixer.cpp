/*
 * sample deadlines with the system-backed generator and keep pending
 * cells in a bounded heap. a host can arm the send clock without consulting
 * the queue, so a send opportunity does not signal a new arrival.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <sodium.h>

#include <algorithm>
#include <tuple>
#include <utility>

#include "timing.hpp"

namespace patchbay::anonymity {
namespace {

void initialize_random( ) {
    static const int STATUS = sodium_init( );
    if (STATUS < 0) {
        throw std::runtime_error("could not initialize anonymity randomness");
    }
}

[[nodiscard]] std::uint64_t random_bits( ) {
    std::uint64_t bits = 0;
    randombytes_buf(&bits, sizeof(bits));
    return bits;
}

}  // namespace

MixQueue::MixQueue(MixOptions options) : options(options) {
    static_cast<void>(detail::check_mean(options.mean_delay));
    if (options.capacity == 0) {
        throw std::invalid_argument("mix queue capacity must be positive");
    }
    initialize_random( );
    pending.reserve(options.capacity);
    cells.reserve(options.capacity);
    free_cells.reserve(options.capacity);
}

bool MixQueue::later(const ScheduledCell& left, const ScheduledCell& right) {
    return std::tie(left.deadline, left.tie_breaker) >
           std::tie(right.deadline, right.tie_breaker);
}

MixAdmission MixQueue::enqueue(const OutboundCell& cell,
                               Clock::time_point   now) {
    if (pending.size( ) == options.capacity) {
        return MixAdmission::FULL;
    }
    const auto DEADLINE = detail::after(
        now, detail::sample_delay(options.mean_delay, random_bits( )));
    if (!DEADLINE) {
        return MixAdmission::NO_DEADLINE;
    }
    const auto INDEX = free_cells.empty( ) ? cells.size( ) : free_cells.back( );
    if (free_cells.empty( )) {
        cells.push_back(cell);
    } else {
        cells.at(INDEX) = cell;
        free_cells.pop_back( );
    }
    pending.push_back(
        {.deadline = *DEADLINE, .tie_breaker = random_bits( ), .index = INDEX});
    std::ranges::push_heap(pending, later);
    return MixAdmission::QUEUED;
}

std::optional<OutboundCell> MixQueue::pop_ready(Clock::time_point now) {
    if (pending.empty( ) || pending.front( ).deadline > now) {
        return std::nullopt;
    }
    std::ranges::pop_heap(pending, later);
    const auto INDEX = pending.back( ).index;
    pending.pop_back( );
    free_cells.push_back(INDEX);
    return cells.at(INDEX);
}

std::optional<Clock::time_point> MixQueue::next_deadline( ) const {
    return pending.empty( ) ? std::nullopt
                            : std::optional{pending.front( ).deadline};
}

std::size_t MixQueue::size( ) const { return pending.size( ); }

SendPacer::SendPacer(std::chrono::milliseconds mean_interval,
                     Clock::time_point         now)
    : mean_interval(detail::check_mean(mean_interval)) {
    initialize_random( );
    deadline =
        detail::after(now, detail::sample_delay(mean_interval, random_bits( )));
}

bool SendPacer::take(Clock::time_point now) {
    if (!deadline || now < *deadline) {
        return false;
    }
    deadline =
        detail::after(now, detail::sample_delay(mean_interval, random_bits( )));
    return true;
}

std::optional<Clock::time_point> SendPacer::next_deadline( ) const {
    return deadline;
}

}  // namespace patchbay::anonymity
