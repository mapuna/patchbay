/*
 * hold one slot for a specific client connection at a destination process.
 * a matching key can bind or cancel the slot while it is pending and before
 * its deadline. observing a pending reservation at or after that deadline
 * marks it expired. the destination supplies its own steady clock time and
 * serializes changes to the reservation.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_RESERVATION_HPP
#define PATCHBAY_SESSION_RESERVATION_HPP

#include <chrono>
#include <cstdint>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/subscription.hpp>
#include <string>
#include <utility>

namespace patchbay {

struct SessionReservationId {
    std::string value;

    bool operator==(const SessionReservationId& other) const = default;
};

struct SessionReservationKey {
    SessionId            session_id;
    SessionGeneration    session_generation;
    NodeId               serving_node_id;
    NodeIncarnation      serving_incarnation;
    SessionReservationId reservation_id;

    bool operator==(const SessionReservationKey& other) const = default;
};

enum class SessionReservationState : std::uint8_t {
    PENDING,
    BOUND,
    CANCELLED,
    EXPIRED,
};

/*
 * keep the reservation in the destination process that holds the slot.
 * serialize changes there and measure expiry with that process's clock.
 */
class SessionReservation {
public:
    using Clock = std::chrono::steady_clock;

    SessionReservation(SessionReservationKey reservation_key,
                       Clock::time_point     expiry)
        : key(std::move(reservation_key)), expires_at(expiry) {}

    SessionReservation(const SessionReservation&)            = delete;
    SessionReservation& operator=(const SessionReservation&) = delete;
    SessionReservation(SessionReservation&&)                 = delete;
    SessionReservation& operator=(SessionReservation&&)      = delete;
    ~SessionReservation( )                                   = default;

    [[nodiscard]] bool try_bind(const SessionReservationKey& presented_key,
                                Clock::time_point            now) {
        return finish_pending(presented_key, now,
                              SessionReservationState::BOUND);
    }

    [[nodiscard]] bool try_cancel(const SessionReservationKey& presented_key,
                                  Clock::time_point            now) {
        return finish_pending(presented_key, now,
                              SessionReservationState::CANCELLED);
    }

    /* record expiry once the destination observes the deadline. */
    [[nodiscard]] SessionReservationState state_at(Clock::time_point now) {
        if (state == SessionReservationState::PENDING && now >= expires_at) {
            state = SessionReservationState::EXPIRED;
        }
        return state;
    }

private:
    [[nodiscard]] bool finish_pending(
        const SessionReservationKey& presented_key, Clock::time_point now,
        SessionReservationState next_state) {
        if (presented_key != key ||
            state_at(now) != SessionReservationState::PENDING) {
            return false;
        }
        state = next_state;
        return true;
    }

    SessionReservationKey   key;
    Clock::time_point       expires_at;
    SessionReservationState state = SessionReservationState::PENDING;
};

}  // namespace patchbay

#endif
