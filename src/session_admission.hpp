/*
 * book client slots at the destination and track them through bind, cancel,
 * expiry, and disconnect. verify the destination node and incarnation, then
 * check active connections and unexpired reservations under the same mutex
 * that protects updates to both counts. keep accepted bookings and capacity
 * refusals for the life of the process so a retry can recover the outcome.
 * inspect a retained decision using its original deadline.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_ADMISSION_HPP
#define PATCHBAY_SESSION_ADMISSION_HPP

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/subscription.hpp>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "active_sessions.hpp"
#include "session_load.hpp"
#include "session_reservation.hpp"

namespace patchbay {

enum class SessionReservationRefusal : std::uint8_t {
    WRONG_DESTINATION,
    ID_CONFLICT,
    FULL,
};

using SessionBookingResult =
    std::variant<SessionReservationState, SessionReservationRefusal>;

/*
 * keep one admission table per destination process. the caller checks that
 * the authority committed the booking before submitting it here.
 */
class SessionAdmission {
public:
    using Clock = SessionReservation::Clock;

    SessionAdmission(NodeId          serving_node_id,
                     NodeIncarnation serving_incarnation, std::size_t limit,
                     Clock::duration lifetime)
        : node_id(std::move(serving_node_id)),
          incarnation(std::move(serving_incarnation)),
          session_limit(limit),
          reservation_lifetime(lifetime),
          active_sessions(node_id, incarnation) {
        if (reservation_lifetime <= Clock::duration::zero( )) {
            throw std::invalid_argument(
                "reservation lifetime must be positive");
        }
    }

    SessionAdmission(const SessionAdmission&)            = delete;
    SessionAdmission& operator=(const SessionAdmission&) = delete;
    SessionAdmission(SessionAdmission&&)                 = delete;
    SessionAdmission& operator=(SessionAdmission&&)      = delete;
    ~SessionAdmission( )                                 = default;

    /* record a new decision or report the current disposition of an old one. */
    [[nodiscard]] SessionBookingResult reserve(
        const SessionReservationKey& key) {
        if (!is_destination(key)) {
            return SessionReservationRefusal::WRONG_DESTINATION;
        }

        const std::scoped_lock LOCK(mutex);
        const auto             NOW    = Clock::now( );
        const auto             RESULT = lookup_booking(key, NOW);
        if (RESULT.has_value( )) {
            return *RESULT;
        }

        if (draining || !measure_load(NOW).has_room(session_limit)) {
            bookings.try_emplace(key.reservation_id.value, key);
            return SessionReservationRefusal::FULL;
        }

        const auto LATEST_START =
            Clock::time_point::max( ) - reservation_lifetime;
        const auto DEADLINE = NOW < LATEST_START ? NOW + reservation_lifetime
                                                 : Clock::time_point::max( );
        const auto INSERTED =
            bookings.try_emplace(key.reservation_id.value, key).first;
        try {
            auto& reservation =
                INSERTED->second.reservation.emplace(key, DEADLINE);
            pending.emplace_back(reservation);
        } catch (...) {
            // keep the record only if its slot can be counted.
            bookings.erase(INSERTED);
            throw;
        }
        return SessionReservationState::PENDING;
    }

    /* report a retained decision or return empty if the id is unknown. */
    [[nodiscard]] std::optional<SessionBookingResult> inspect(
        const SessionReservationKey& key) {
        if (!is_destination(key)) {
            return SessionReservationRefusal::WRONG_DESTINATION;
        }

        const std::scoped_lock LOCK(mutex);
        return lookup_booking(key, Clock::now( ));
    }

    /*
     * accept a connection once. a reserve retry reports whether it bound.
     */
    [[nodiscard]] bool try_bind(const SessionReservationKey& key) {
        const std::scoped_lock LOCK(mutex);
        auto*                  reservation = find_reservation(key);
        const auto             NOW         = Clock::now( );
        return reservation != nullptr &&
               reservation->state_at(NOW) == SessionReservationState::PENDING &&
               active_sessions.try_bind(*reservation, key, NOW);
    }

    /* a retained bound outcome can outlive the physical connection. */
    [[nodiscard]] bool is_active(const SessionReservationKey& key) {
        const std::scoped_lock LOCK(mutex);
        return active_sessions.contains(key.session_id,
                                        key.session_generation) &&
               lookup_booking(key, Clock::now( )) ==
                   SessionBookingResult{SessionReservationState::BOUND};
    }

    [[nodiscard]] bool try_cancel(const SessionReservationKey& key) {
        const std::scoped_lock LOCK(mutex);
        auto*                  reservation = find_reservation(key);
        return reservation != nullptr &&
               reservation->try_cancel(key, Clock::now( ));
    }

    [[nodiscard]] bool close(const SessionId&  session_id,
                             SessionGeneration generation) {
        const std::scoped_lock LOCK(mutex);
        return active_sessions.close(session_id, generation);
    }

    [[nodiscard]] SessionLoad load( ) {
        const std::scoped_lock LOCK(mutex);
        return measure_load(Clock::now( ));
    }

    /* close new admission while retaining the results of earlier bookings. */
    void set_draining(bool value) {
        const std::scoped_lock LOCK(mutex);
        draining = value;
    }

private:
    struct Booking {
        explicit Booking(SessionReservationKey reservation_key)
            : key(std::move(reservation_key)) {}

        SessionReservationKey             key;
        std::optional<SessionReservation> reservation;
    };

    [[nodiscard]] bool is_destination(const SessionReservationKey& key) const {
        return key.serving_node_id == node_id &&
               key.serving_incarnation == incarnation;
    }

    /* use the same recorded result for a retry and an inspection. */
    [[nodiscard]] std::optional<SessionBookingResult> lookup_booking(
        const SessionReservationKey& key, Clock::time_point now) {
        const auto POSITION = bookings.find(key.reservation_id.value);
        if (POSITION == bookings.end( )) {
            return std::nullopt;
        }
        auto& booking = POSITION->second;
        if (booking.key != key) {
            return SessionReservationRefusal::ID_CONFLICT;
        }
        if (booking.reservation.has_value( )) {
            return booking.reservation->state_at(now);
        }
        return SessionReservationRefusal::FULL;
    }

    [[nodiscard]] SessionReservation* find_reservation(
        const SessionReservationKey& key) {
        const auto POSITION = bookings.find(key.reservation_id.value);
        if (POSITION == bookings.end( ) || POSITION->second.key != key) {
            return nullptr;
        }
        auto& reservation = POSITION->second.reservation;
        return reservation.has_value( ) ? &*reservation : nullptr;
    }

    [[nodiscard]] SessionLoad measure_load(Clock::time_point now) {
        const auto LOAD =
            measure_session_load(active_sessions.size( ), pending, now);
        if (LOAD.pending_reservations != pending.size( )) {
            std::erase_if(pending, [now](SessionReservation& reservation) {
                return reservation.state_at(now) !=
                       SessionReservationState::PENDING;
            });
        }
        return LOAD;
    }

    NodeId          node_id;
    NodeIncarnation incarnation;
    std::size_t     session_limit;
    Clock::duration reservation_lifetime;
    std::mutex      mutex;
    ActiveSessions  active_sessions;
    bool            draining = false;
    // retain decisions for this incarnation so delayed retries can reconcile.
    std::map<std::string, Booking>                          bookings;
    std::vector<std::reference_wrapper<SessionReservation>> pending;
};

}  // namespace patchbay

#endif
