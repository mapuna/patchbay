/*
 * convert uniformly sampled bits to exponentially distributed elapsed
 * times. keep the arithmetic separate from the randomness so the clock
 * boundaries can be tested without waiting on a real clock.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_ANONYMITY_TIMING_HPP
#define PATCHBAY_ANONYMITY_TIMING_HPP

#include <cmath>
#include <patchbay/anonymity/mixer.hpp>
#include <stdexcept>

namespace patchbay::anonymity::detail {

inline constexpr auto MAX_MEAN = std::chrono::hours(24);

[[nodiscard]] inline std::chrono::milliseconds check_mean(
    std::chrono::milliseconds mean) {
    if (mean <= std::chrono::milliseconds::zero( ) || mean > MAX_MEAN) {
        throw std::invalid_argument(
            "mix interval must be between 1 ms and 24 hours");
    }
    return mean;
}

[[nodiscard]] inline Clock::duration sample_delay(
    std::chrono::milliseconds mean, std::uint64_t bits) {
    constexpr int          UNIFORM_BITS = 52;
    constexpr unsigned int SHIFT        = 64 - UNIFORM_BITS;
    // take the midpoint of a uniform bin so log always sees a value in (0, 1).
    const double UNIT =
        std::ldexp(static_cast<double>(bits >> SHIFT) + 0.5, -UNIFORM_BITS);
    return std::chrono::ceil<Clock::duration>(
        std::chrono::duration<double>(mean) * -std::log(UNIT));
}

[[nodiscard]] inline std::optional<Clock::time_point> after(
    Clock::time_point now, Clock::duration delay) {
    if (now > Clock::time_point::max( ) - delay) {
        return std::nullopt;
    }
    return now + delay;
}

}  // namespace patchbay::anonymity::detail

#endif
