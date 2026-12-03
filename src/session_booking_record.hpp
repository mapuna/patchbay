/*
 * record a destination's reply for a committed session booking. compare the
 * expected revision, authenticated destination, and full reservation key
 * before applying an observation. a pending reply can advance to a bind,
 * cancellation, or expiry. retain terminal results so delayed replies cannot
 * change the booking's disposition.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_BOOKING_RECORD_HPP
#define PATCHBAY_SESSION_BOOKING_RECORD_HPP

#include <cstdint>
#include <limits>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>

#include "session_admission.hpp"
#include "session_ingress.hpp"
#include "session_reservation.hpp"

namespace patchbay {

struct SessionBookingRecord {
    SessionReservationKey               key;
    std::uint64_t                       revision = 0;
    std::optional<SessionBookingResult> result   = std::nullopt;

    [[nodiscard]] std::optional<SessionBookingReply> recorded_reply( ) const {
        if (!result.has_value( )) {
            return std::nullopt;
        }
        return SessionBookingReply{key, *result};
    }
};

enum class SessionBookingUpdate : std::uint8_t {
    UNRESOLVED,
    RECORDED,
    ALREADY_RECORDED,
    STALE_REVISION,
    CONFLICTING_REPLY,
    REVISION_EXHAUSTED,
};

/*
 * apply under the authority's serialized command processing. the caller
 * authenticates the reply's node and process before submitting the command.
 */
[[nodiscard]] inline SessionBookingUpdate record_session_booking_reply(
    SessionBookingRecord& record, std::uint64_t expected_revision,
    const NodeId&                             authenticated_node_id,
    const NodeIncarnation&                    authenticated_incarnation,
    const std::optional<SessionBookingReply>& reply) {
    if (authenticated_node_id != record.key.serving_node_id ||
        authenticated_incarnation != record.key.serving_incarnation ||
        !reply.has_value( ) || reply->key != record.key) {
        return SessionBookingUpdate::UNRESOLVED;
    }
    if (record.revision != expected_revision) {
        return SessionBookingUpdate::STALE_REVISION;
    }

    const auto&                result = reply->result;
    const SessionBookingResult PENDING{SessionReservationState::PENDING};
    const bool                 COMPLETES_RESERVATION =
        result == SessionBookingResult{SessionReservationState::BOUND} ||
        result == SessionBookingResult{SessionReservationState::CANCELLED} ||
        result == SessionBookingResult{SessionReservationState::EXPIRED};
    if (!COMPLETES_RESERVATION && result != PENDING &&
        result != SessionBookingResult{SessionReservationRefusal::FULL} &&
        result !=
            SessionBookingResult{SessionReservationRefusal::ID_CONFLICT}) {
        return SessionBookingUpdate::UNRESOLVED;
    }
    if (record.result.has_value( )) {
        if (*record.result == result) {
            return SessionBookingUpdate::ALREADY_RECORDED;
        }
        if (*record.result != PENDING || !COMPLETES_RESERVATION) {
            return SessionBookingUpdate::CONFLICTING_REPLY;
        }
    }
    if (record.revision == (std::numeric_limits<std::uint64_t>::max)( )) {
        return SessionBookingUpdate::REVISION_EXHAUSTED;
    }

    record.result = result;
    ++record.revision;
    return SessionBookingUpdate::RECORDED;
}

}  // namespace patchbay

#endif
