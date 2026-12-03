/*
 * decide where ingress can send a client using the authority's current
 * booking and the destination's recorded reply. route with the exact key
 * when the slot is pending, or report a completed bind on recovery. propose
 * another node only when the destination confirms that the old slot can
 * never bind. reconcile missing or mismatched replies at the old destination.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_INGRESS_HPP
#define PATCHBAY_SESSION_INGRESS_HPP

#include <cstdint>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <span>
#include <utility>
#include <variant>
#include <vector>

#include "session_admission.hpp"
#include "session_placement.hpp"
#include "session_reservation.hpp"

namespace patchbay {

struct SessionBookingReply {
    SessionBookingReply(SessionReservationKey reservation,
                        SessionBookingResult  outcome)
        : key(std::move(reservation)), result(outcome) {}

    SessionReservationKey key;
    SessionBookingResult  result;
};

struct SessionIngressRoute {
    SessionReservationKey reservation;
};

struct SessionIngressCandidate {
    NodeId node_id;
};

enum class SessionIngressStatus : std::uint8_t {
    RECONCILE,
    ALREADY_BOUND,
    ID_CONFLICT,
    NO_CANDIDATE,
};

using SessionIngressDecision =
    std::variant<SessionIngressStatus, SessionIngressRoute,
                 SessionIngressCandidate>;

/*
 * read the current booking and recorded reply together from the authority.
 * the authority records replies only from the authenticated destination.
 * candidates must be eligible and still available to try in this round.
 */
[[nodiscard]] inline SessionIngressDecision resolve_session_ingress(
    const SessionReservationKey&               committed_booking,
    const std::optional<SessionBookingReply>&  committed_reply,
    std::span<const SessionPlacementCandidate> candidates) {
    if (!committed_reply.has_value( ) ||
        committed_reply->key != committed_booking) {
        return SessionIngressStatus::RECONCILE;
    }

    const auto& result = committed_reply->result;
    if (result == SessionBookingResult{SessionReservationState::PENDING}) {
        return SessionIngressRoute{.reservation = committed_booking};
    }
    if (result == SessionBookingResult{SessionReservationState::BOUND}) {
        return SessionIngressStatus::ALREADY_BOUND;
    }
    if (result ==
        SessionBookingResult{SessionReservationRefusal::ID_CONFLICT}) {
        return SessionIngressStatus::ID_CONFLICT;
    }
    if (result != SessionBookingResult{SessionReservationRefusal::FULL} &&
        result != SessionBookingResult{SessionReservationState::CANCELLED} &&
        result != SessionBookingResult{SessionReservationState::EXPIRED}) {
        // a reply from the wrong destination cannot settle the original
        // booking.
        return SessionIngressStatus::RECONCILE;
    }

    std::vector<SessionPlacementCandidate> alternatives;
    alternatives.reserve(candidates.size( ));
    for (const auto& candidate : candidates) {
        if (candidate.node_id != committed_booking.serving_node_id) {
            alternatives.push_back(candidate);
        }
    }
    auto candidate = choose_session_destination(alternatives);
    if (!candidate.has_value( )) {
        return SessionIngressStatus::NO_CANDIDATE;
    }
    return SessionIngressCandidate{.node_id = std::move(*candidate)};
}

}  // namespace patchbay

#endif
