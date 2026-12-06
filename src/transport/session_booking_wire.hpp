/*
 * translate reservation keys and destination decisions between peer control
 * messages and the admission table. require every part of the key, including
 * the presence of the session generation because zero is valid. map only
 * known booking outcomes. an inspection with no record leaves the original
 * booking unresolved. the destination supplies and checks its own deadline.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_SESSION_BOOKING_WIRE_HPP
#define PATCHBAY_TRANSPORT_SESSION_BOOKING_WIRE_HPP

#include <array>
#include <optional>

#include "../session_admission.hpp"
#include "../session_reservation.hpp"
#include "peer_control.pb.h"

namespace patchbay::transport {

/* write the original key, including its exact destination process. */
[[nodiscard]] inline v1::ReservationKey encode_reservation_key(
    const SessionReservationKey& key) {
    v1::ReservationKey message;
    message.set_session_id(key.session_id.value);
    message.set_session_generation(key.session_generation.value);
    message.mutable_destination( )->set_node_id(key.serving_node_id.value);
    message.mutable_destination( )->set_incarnation(
        key.serving_incarnation.value);
    message.set_reservation_id(key.reservation_id.value);
    return message;
}

/* reject an incomplete key before the caller uses it for an admission call. */
[[nodiscard]] inline std::optional<SessionReservationKey>
decode_reservation_key(const v1::ReservationKey& message) {
    if (message.session_id( ).empty( ) || !message.has_session_generation( ) ||
        !message.has_destination( ) ||
        message.destination( ).node_id( ).empty( ) ||
        message.destination( ).incarnation( ).empty( ) ||
        message.reservation_id( ).empty( )) {
        return std::nullopt;
    }
    return SessionReservationKey{
        .session_id          = {.value = message.session_id( )},
        .session_generation  = {.value = message.session_generation( )},
        .serving_node_id     = {.value = message.destination( ).node_id( )},
        .serving_incarnation = {.value = message.destination( ).incarnation( )},
        .reservation_id      = {.value = message.reservation_id( )},
    };
}

namespace detail {

/* map each retained destination decision to its protocol value. */
struct BookingOutcomeMapping {
    SessionBookingResult result;
    v1::BookingOutcome   outcome;
};

inline constexpr std::array BOOKING_OUTCOMES{
    BookingOutcomeMapping{.result  = SessionReservationState::PENDING,
                          .outcome = v1::BOOKING_OUTCOME_PENDING},
    BookingOutcomeMapping{.result  = SessionReservationState::BOUND,
                          .outcome = v1::BOOKING_OUTCOME_BOUND},
    BookingOutcomeMapping{.result  = SessionReservationState::CANCELLED,
                          .outcome = v1::BOOKING_OUTCOME_CANCELLED},
    BookingOutcomeMapping{.result  = SessionReservationState::EXPIRED,
                          .outcome = v1::BOOKING_OUTCOME_EXPIRED},
    BookingOutcomeMapping{.result  = SessionReservationRefusal::FULL,
                          .outcome = v1::BOOKING_OUTCOME_FULL},
    BookingOutcomeMapping{.result  = SessionReservationRefusal::ID_CONFLICT,
                          .outcome = v1::BOOKING_OUTCOME_ID_CONFLICT},
    BookingOutcomeMapping{
        .result  = SessionReservationRefusal::WRONG_DESTINATION,
        .outcome = v1::BOOKING_OUTCOME_WRONG_DESTINATION},
};

}  // namespace detail

/* return an empty result if the local decision has no wire representation. */
[[nodiscard]] inline std::optional<v1::BookingOutcome> encode_booking_outcome(
    const SessionBookingResult& result) {
    for (const auto& entry : detail::BOOKING_OUTCOMES) {
        if (entry.result == result) {
            return entry.outcome;
        }
    }
    return std::nullopt;
}

/* return an empty result for no record, an omitted outcome, or an unknown
 * value. */
[[nodiscard]] inline std::optional<SessionBookingResult> decode_booking_outcome(
    v1::BookingOutcome outcome) {
    for (const auto& entry : detail::BOOKING_OUTCOMES) {
        if (entry.outcome == outcome) {
            return entry.result;
        }
    }
    return std::nullopt;
}

}  // namespace patchbay::transport

#endif
