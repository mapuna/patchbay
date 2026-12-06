/*
 * serialize local booking commands for each session generation. commit one
 * reservation key before sending it to a destination and record its verified
 * reply against the current revision. replace the key only after a refusal,
 * cancellation, or expiry that rules out a bind. keep used reservation ids
 * for the life of this authority so an older key cannot become current again.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_BOOKING_AUTHORITY_HPP
#define PATCHBAY_SESSION_BOOKING_AUTHORITY_HPP

#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/subscription.hpp>
#include <set>
#include <string>
#include <tuple>
#include <type_traits>

#include "session_admission.hpp"
#include "session_booking_record.hpp"
#include "session_booking_recovery.hpp"
#include "session_reservation.hpp"

namespace patchbay {

enum class SessionBookingCommit : std::uint8_t {
    STALE_REVISION,
    COMMITTED,
    ALREADY_CURRENT,
    REPLACEMENT_BLOCKED,
    RESERVATION_ID_REUSED,
    REVISION_EXHAUSTED,
};

/* apply booking commands in memory. the caller authorizes proposals and peers.
 */
class LocalSessionBookingAuthority {
    using ConnectionKey = std::tuple<SessionId, SessionGeneration>;

public:
    struct Checkpoint {
        std::map<ConnectionKey, SessionBookingRecord, std::less<>> bookings;
        std::set<std::string> used_reservation_ids;
    };

    [[nodiscard]] Checkpoint checkpoint( ) const {
        const std::scoped_lock LOCK(mutex);
        return {.bookings             = bookings,
                .used_reservation_ids = used_reservation_ids};
    }

    void restore(Checkpoint saved) {
        const std::scoped_lock LOCK(mutex);
        bookings             = std::move(saved.bookings);
        used_reservation_ids = std::move(saved.used_reservation_ids);
    }

    /* use an empty expected revision for the first booking of a generation. */
    [[nodiscard]] SessionBookingCommit commit_booking(
        const SessionReservationKey& proposed,
        std::optional<std::uint64_t> expected_revision) {
        const std::scoped_lock LOCK(mutex);
        const auto             POSITION = bookings.find(
            std::tie(proposed.session_id, proposed.session_generation));

        std::uint64_t next_revision = 0;
        if (POSITION != bookings.end( )) {
            const auto& current = POSITION->second;
            if (current.key == proposed) {
                return SessionBookingCommit::ALREADY_CURRENT;
            }
            if (expected_revision != current.revision) {
                return SessionBookingCommit::STALE_REVISION;
            }
            if (!may_replace(current)) {
                return SessionBookingCommit::REPLACEMENT_BLOCKED;
            }
            if (current.revision ==
                (std::numeric_limits<std::uint64_t>::max)( )) {
                return SessionBookingCommit::REVISION_EXHAUSTED;
            }
            next_revision = current.revision + 1;
        } else if (expected_revision.has_value( )) {
            return SessionBookingCommit::STALE_REVISION;
        }

        return store_booking(proposed, next_revision);
    }

    [[nodiscard]] std::optional<SessionBookingRecord> read_current(
        const SessionId& session_id, SessionGeneration generation) const {
        const std::scoped_lock LOCK(mutex);
        const auto POSITION = bookings.find(std::tie(session_id, generation));
        if (POSITION == bookings.end( )) {
            return std::nullopt;
        }
        return POSITION->second;
    }

    [[nodiscard]] SessionBookingUpdate submit_reply(
        const SessionReservationKey& original, std::uint64_t expected_revision,
        const SessionBookingInspection& observation) {
        const std::scoped_lock LOCK(mutex);
        const auto             POSITION = bookings.find(
            std::tie(original.session_id, original.session_generation));
        if (POSITION == bookings.end( ) || POSITION->second.key != original) {
            return SessionBookingUpdate::UNRESOLVED;
        }
        return record_session_booking_reply(
            POSITION->second, expected_revision,
            observation.authenticated_node_id,
            observation.authenticated_incarnation, observation.reply);
    }

private:
    [[nodiscard]] static bool may_replace(const SessionBookingRecord& current) {
        return current.result ==
                   SessionBookingResult{SessionReservationRefusal::FULL} ||
               current.result ==
                   SessionBookingResult{SessionReservationState::CANCELLED} ||
               current.result ==
                   SessionBookingResult{SessionReservationState::EXPIRED};
    }

    [[nodiscard]] SessionBookingCommit store_booking(
        const SessionReservationKey& proposed, std::uint64_t revision) {
        const auto [id_position, inserted] =
            used_reservation_ids.emplace(proposed.reservation_id.value);
        if (!inserted) {
            return SessionBookingCommit::RESERVATION_ID_REUSED;
        }

        static_assert(std::is_nothrow_move_assignable_v<SessionBookingRecord>);
        try {
            bookings.insert_or_assign(
                ConnectionKey{proposed.session_id, proposed.session_generation},
                SessionBookingRecord{.key = proposed, .revision = revision});
        } catch (...) {
            // a failed record update leaves the id available for retry.
            used_reservation_ids.erase(id_position);
            throw;
        }
        return SessionBookingCommit::COMMITTED;
    }

    mutable std::mutex                                         mutex;
    std::map<ConnectionKey, SessionBookingRecord, std::less<>> bookings;
    std::set<std::string> used_reservation_ids;
};

}  // namespace patchbay

#endif
