/*
 * verify bounded cell mixing, the delay distribution, and timer behavior.
 * advance a test clock so the checks need no sleeps or network sockets.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <cmath>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <source_location>
#include <stdexcept>

#include "timing.hpp"

namespace {

using namespace patchbay::anonymity;
using namespace std::chrono_literals;

void check(bool                 ok,
           std::source_location location = std::source_location::current( )) {
    if (!ok) {
        std::cerr << location.file_name( ) << ':' << location.line( )
                  << ": anonymity scheduling check failed\n";
        std::abort( );
    }
}

template <typename Constructor>
void reject_options(const Constructor& construct) {
    try {
        construct( );
    } catch (const std::invalid_argument&) {
        return;
    }
    check(false);
}

void check_sampling( ) {
    constexpr auto NOW  = Clock::time_point{ };
    constexpr auto MEAN = 100ms;
    constexpr auto LOW  = std::uint64_t{0};
    constexpr auto HIGH = std::numeric_limits<std::uint64_t>::max( );
    const auto     SLOW = detail::sample_delay(MEAN, LOW);
    const auto     FAST = detail::sample_delay(MEAN, HIGH);
    check(FAST > Clock::duration::zero( ));
    check(SLOW > 3s && SLOW < 4s);
    check(detail::after(NOW + 1ms, FAST) < detail::after(NOW, SLOW));
    check(!detail::after(Clock::time_point::max( ), FAST));

    constexpr std::uint64_t SAMPLES              = 100'000;
    constexpr auto          STEP                 = HIGH / SAMPLES;
    const double            EXPECTED_WITHIN_MEAN = 1.0 - std::exp(-1.0);
    constexpr double        TOLERANCE            = 1.0 / SAMPLES;
    std::uint64_t           within_mean          = 0;
    // integrate the sampler across evenly spaced inputs to avoid sampling
    // noise.
    for (std::uint64_t index = 0; index < SAMPLES; ++index) {
        const auto BIN_CENTER = index * STEP + STEP / 2;
        if (detail::sample_delay(MEAN, BIN_CENTER) <= MEAN) {
            ++within_mean;
        }
    }
    const auto FRACTION = static_cast<double>(within_mean) / SAMPLES;
    check(std::abs(FRACTION - EXPECTED_WITHIN_MEAN) < TOLERANCE);
}

void check_queue( ) {
    constexpr std::uint32_t CAPACITY = 16;
    constexpr auto          NOW      = Clock::time_point{ };
    MixQueue                queue({.capacity = CAPACITY, .mean_delay = 100ms});
    check(!queue.next_deadline( ));
    check(!queue.pop_ready(NOW));
    for (std::uint32_t hop = 0; hop < CAPACITY; ++hop) {
        OutboundCell cell{.next_hop = hop, .bytes = {}};
        cell.bytes.back( ) = static_cast<std::byte>(hop);
        check(queue.enqueue(cell, NOW) == MixAdmission::QUEUED);
    }
    const OutboundCell EXTRA{.next_hop = CAPACITY, .bytes = {}};
    check(queue.enqueue(EXTRA, NOW) == MixAdmission::FULL);
    check(queue.size( ) == CAPACITY);
    check(!queue.pop_ready(NOW));

    std::array<bool, CAPACITY> seen{ };
    auto                       deadline = NOW;
    while (const auto NEXT = queue.next_deadline( )) {
        check(*NEXT >= deadline);
        deadline        = *NEXT;
        const auto CELL = queue.pop_ready(deadline);
        if (!CELL) {
            throw std::runtime_error("mix queue missed a ready cell");
        }
        check(!seen.at(CELL->next_hop));
        check(CELL->bytes.back( ) == static_cast<std::byte>(CELL->next_hop));
        seen.at(CELL->next_hop) = true;
    }
    for (const bool RECEIVED : seen) {
        check(RECEIVED);
    }
    check(queue.size( ) == 0);
    check(queue.enqueue(EXTRA, Clock::time_point::max( )) ==
          MixAdmission::NO_DEADLINE);
    check(queue.enqueue(EXTRA, deadline) == MixAdmission::QUEUED);
    const auto CELL = queue.pop_ready(Clock::time_point::max( ));
    check(CELL && CELL->next_hop == CAPACITY);
}

void check_pacer( ) {
    constexpr auto NOW = Clock::time_point{ };
    SendPacer      pacer(100ms, NOW);
    const auto     FIRST = pacer.next_deadline( );
    if (!FIRST) {
        throw std::runtime_error("send pacer had no initial deadline");
    }
    check(*FIRST > NOW);
    check(!pacer.take(NOW));
    const auto LATE = *FIRST + 1h;
    check(pacer.take(LATE));
    check(pacer.next_deadline( ) > LATE);
    check(!pacer.take(LATE));
    check(pacer.take(Clock::time_point::max( )));
    check(!pacer.next_deadline( ));
    check(!pacer.take(Clock::time_point::max( )));
}

}  // namespace

int main( ) {
    reject_options(
        [] { const MixQueue QUEUE({.capacity = 0, .mean_delay = 1ms}); });
    reject_options([] { const SendPacer PACER(0ms, Clock::time_point{ }); });
    reject_options([] { const SendPacer PACER(25h, Clock::time_point{ }); });
    check_sampling( );
    check_queue( );
    check_pacer( );
}
