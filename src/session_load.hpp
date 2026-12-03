/*
 * measure the slots in use at a destination. start with its active connection
 * count and add only reservations still pending at the supplied clock time.
 * a bind moves one slot from pending to active. a new slot fits only when
 * the sum is representable and falls below the configured limit.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_LOAD_HPP
#define PATCHBAY_SESSION_LOAD_HPP

#include <cstddef>
#include <functional>
#include <limits>
#include <optional>
#include <span>

#include "session_reservation.hpp"

namespace patchbay {

struct SessionLoad {
    std::size_t active_sessions      = 0;
    std::size_t pending_reservations = 0;

    [[nodiscard]] std::optional<std::size_t> total( ) const {
        constexpr auto MAX_COUNT = (std::numeric_limits<std::size_t>::max)( );
        // check for std::size_t overflow before adding the two counts.
        if (pending_reservations > MAX_COUNT - active_sessions) {
            return std::nullopt;
        }
        return active_sessions + pending_reservations;
    }

    [[nodiscard]] bool has_room(std::size_t session_limit) const {
        const auto USED_SLOTS = total( );
        return USED_SLOTS.has_value( ) && *USED_SLOTS < session_limit;
    }
};

/*
 * take both counts within one serialized admission decision at the destination.
 * pass each reservation once. when a connection binds, the active count
 * accounts for its slot and the reservation stops counting as pending.
 */
[[nodiscard]] inline SessionLoad measure_session_load(
    std::size_t                                                 active_sessions,
    std::span<const std::reference_wrapper<SessionReservation>> reservations,
    SessionReservation::Clock::time_point                       now) {
    SessionLoad load{.active_sessions = active_sessions};
    for (SessionReservation& reservation : reservations) {
        if (reservation.state_at(now) == SessionReservationState::PENDING) {
            ++load.pending_reservations;
        }
    }
    return load;
}

}  // namespace patchbay

#endif
