/*
 * deliver or recover one committed booking at its authenticated destination.
 * read the current key and revision before reserving or inspecting a slot.
 * submit the matching reply with that revision and reread after a stale
 * revision or uncertain submission. a replacement ends work on the old key.
 * only an authority read or a confirmed commit supplies a recorded result.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_BOOKING_RECOVERY_HPP
#define PATCHBAY_SESSION_BOOKING_RECOVERY_HPP

#include <cstdint>
#include <functional>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/subscription.hpp>
#include <utility>
#include <variant>

#include "session_admission.hpp"
#include "session_booking_record.hpp"
#include "session_ingress.hpp"
#include "session_reservation.hpp"

namespace patchbay {

struct SessionBookingInspection {
    NodeId                             authenticated_node_id;
    NodeIncarnation                    authenticated_incarnation;
    std::optional<SessionBookingReply> reply;
};

using SessionBookingRead   = std::function<std::optional<SessionBookingRecord>(
    const SessionId&, SessionGeneration)>;
using SessionBookingSubmit = std::function<std::optional<SessionBookingUpdate>(
    const SessionReservationKey&, std::uint64_t,
    const SessionBookingInspection&)>;

/*
 * read from current committed state. inspect the original key without
 * booking a slot and get the responding identity from the transport.
 * submit a conditional command and return its committed apply result.
 * an empty submission result means the outcome still needs confirmation.
 */
struct SessionBookingRecoveryOperations {
    SessionBookingRead read_current;
    std::function<SessionBookingInspection(const SessionReservationKey&)>
                         inspect_destination;
    SessionBookingSubmit submit_reply;
};

/* use the node and incarnation verified on the channel used to reserve. */
struct SessionBookingReserveEndpoint {
    NodeId          node_id;
    NodeIncarnation incarnation;
    std::function<std::optional<SessionBookingReply>(
        const SessionReservationKey&)>
        reserve;
};

enum class SessionBookingRecoveryStatus : std::uint8_t {
    UNRESOLVED,
    BOOKING_CHANGED,
    SUBMISSION_UNKNOWN,
    DELIVERY_UNKNOWN,
};

using SessionBookingRecoveryResult =
    std::variant<SessionBookingRecoveryStatus, SessionBookingUpdate,
                 SessionBookingRecord>;

namespace detail {

[[nodiscard]] inline std::optional<SessionBookingRecord> read_current_booking(
    const SessionReservationKey& original,
    const SessionBookingRead&    read_current) {
    try {
        return read_current(original.session_id, original.session_generation);
    } catch (...) {
        return std::nullopt;
    }
}

/* recover the committed outcome after command submission. */
[[nodiscard]] inline SessionBookingRecoveryResult finish_booking_submission(
    SessionBookingRecord proposed, const SessionBookingRead& read_current,
    std::optional<SessionBookingUpdate> submitted) {
    if (submitted == SessionBookingUpdate::RECORDED) {
        return SessionBookingRecoveryResult{std::move(proposed)};
    }
    if (submitted.has_value( ) &&
        submitted != SessionBookingUpdate::STALE_REVISION &&
        submitted != SessionBookingUpdate::ALREADY_RECORDED &&
        submitted != SessionBookingUpdate::UNRESOLVED) {
        return *submitted;
    }

    auto current = read_current_booking(proposed.key, read_current);
    if (current.has_value( ) && current->key != proposed.key) {
        return SessionBookingRecoveryStatus::BOOKING_CHANGED;
    }
    // a pending read cannot settle an unconfirmed terminal observation.
    if (current.has_value( ) && current->result.has_value( ) &&
        (current->result !=
             SessionBookingResult{SessionReservationState::PENDING} ||
         current->result == proposed.result)) {
        return std::move(*current);
    }
    if (submitted.has_value( )) {
        return *submitted;
    }
    return SessionBookingRecoveryStatus::SUBMISSION_UNKNOWN;
}

/* validate outside authority locks and publish only a committed result. */
[[nodiscard]] inline SessionBookingRecoveryResult submit_booking_observation(
    SessionBookingRecord record, const SessionBookingInspection& observation,
    const SessionBookingRead&   read_current,
    const SessionBookingSubmit& submit_reply) {
    const auto EXPECTED_REVISION = record.revision;

    // check the observation against a copy of the committed record.
    const auto VALIDATION = record_session_booking_reply(
        record, EXPECTED_REVISION, observation.authenticated_node_id,
        observation.authenticated_incarnation, observation.reply);
    if (VALIDATION == SessionBookingUpdate::ALREADY_RECORDED) {
        return SessionBookingRecoveryResult{std::move(record)};
    }
    if (VALIDATION != SessionBookingUpdate::RECORDED) {
        return VALIDATION;
    }
    if (!submit_reply) {
        return SessionBookingRecoveryStatus::UNRESOLVED;
    }

    const auto SUBMITTED = [&]( ) -> std::optional<SessionBookingUpdate> {
        try {
            return submit_reply(record.key, EXPECTED_REVISION, observation);
        } catch (...) {
            // the command may have committed before the reply was lost.
            return std::nullopt;
        }
    }( );
    return finish_booking_submission(std::move(record), read_current,
                                     SUBMITTED);
}

}  // namespace detail

/*
 * perform one recovery attempt outside authority and admission locks.
 * a returned record is for the original key and can be used by ingress.
 */
[[nodiscard]] inline SessionBookingRecoveryResult recover_session_booking(
    const SessionReservationKey&            original,
    const SessionBookingRecoveryOperations& operations) {
    const SessionBookingResult PENDING{SessionReservationState::PENDING};

    auto record =
        detail::read_current_booking(original, operations.read_current);
    if (!record.has_value( )) {
        return SessionBookingRecoveryStatus::UNRESOLVED;
    }
    if (record->key != original) {
        return SessionBookingRecoveryStatus::BOOKING_CHANGED;
    }
    if (record->result.has_value( ) && record->result != PENDING) {
        return std::move(*record);
    }

    const auto INSPECTION = [&]( ) -> std::optional<SessionBookingInspection> {
        try {
            return operations.inspect_destination(original);
        } catch (...) {
            return std::nullopt;
        }
    }( );
    if (!INSPECTION.has_value( )) {
        return SessionBookingRecoveryStatus::UNRESOLVED;
    }

    return detail::submit_booking_observation(std::move(*record), *INSPECTION,
                                              operations.read_current,
                                              operations.submit_reply);
}

/* deliver one committed key outside authority and transport locks. */
[[nodiscard]] inline SessionBookingRecoveryResult dispatch_session_booking(
    const SessionReservationKey&         original,
    const SessionBookingRead&            read_current,
    const SessionBookingSubmit&          submit_reply,
    const SessionBookingReserveEndpoint& endpoint) {
    auto record = detail::read_current_booking(original, read_current);
    if (!record.has_value( )) {
        return SessionBookingRecoveryStatus::UNRESOLVED;
    }
    if (record->key != original) {
        return SessionBookingRecoveryStatus::BOOKING_CHANGED;
    }
    if (record->result.has_value( )) {
        return std::move(*record);
    }
    if (endpoint.node_id != original.serving_node_id ||
        endpoint.incarnation != original.serving_incarnation ||
        !endpoint.reserve || !submit_reply) {
        return SessionBookingRecoveryStatus::UNRESOLVED;
    }

    SessionBookingInspection observation{
        .authenticated_node_id     = endpoint.node_id,
        .authenticated_incarnation = endpoint.incarnation,
        .reply                     = std::nullopt,
    };
    try {
        observation.reply = endpoint.reserve(original);
    } catch (...) {
        return SessionBookingRecoveryStatus::DELIVERY_UNKNOWN;
    }
    if (!observation.reply.has_value( )) {
        return SessionBookingRecoveryStatus::DELIVERY_UNKNOWN;
    }
    return detail::submit_booking_observation(std::move(*record), observation,
                                              read_current, submit_reply);
}

}  // namespace patchbay

#endif
