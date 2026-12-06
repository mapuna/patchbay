/*
 * turn an eligible placement into a committed booking for one connection.
 * use the selected node's verified incarnation and allocate an id only for
 * a new attempt. keep the current key while its outcome is unresolved or it
 * has bound. replace a finished booking against its revision, and read the
 * authority's current key when a competing proposal wins.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SESSION_BOOKING_PROPOSAL_HPP
#define PATCHBAY_SESSION_BOOKING_PROPOSAL_HPP

#include <cstdint>
#include <functional>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/source_assignment.hpp>
#include <patchbay/subscription.hpp>
#include <span>
#include <utility>
#include <variant>
#include <vector>

#include "session_booking_authority.hpp"
#include "session_booking_record.hpp"
#include "session_ingress.hpp"
#include "session_placement.hpp"
#include "session_reservation.hpp"

namespace patchbay {

struct SessionBookingCandidate {
    SessionPlacementCandidate placement;
    NodeIncarnation           incarnation;
};

using SessionReservationIdAllocator =
    std::function<std::optional<SessionReservationId>( )>;

enum class SessionBookingProposalStatus : std::uint8_t {
    NO_CANDIDATE,
    DESTINATION_UNVERIFIED,
    ID_UNAVAILABLE,
};

using SessionBookingProposalResult =
    std::variant<SessionBookingProposalStatus, SessionBookingCommit,
                 SessionBookingRecord>;

namespace detail {

[[nodiscard]] inline SessionIngressDecision choose_booking_candidate(
    const std::optional<SessionBookingRecord>& current,
    std::span<const SessionBookingCandidate>   candidates) {
    std::vector<SessionPlacementCandidate> placement;
    placement.reserve(candidates.size( ));
    for (const auto& candidate : candidates) {
        placement.push_back(candidate.placement);
    }
    if (current.has_value( )) {
        return resolve_session_ingress(current->key, current->recorded_reply( ),
                                       placement);
    }
    auto selected = choose_session_destination(placement);
    if (!selected.has_value( )) {
        return SessionIngressStatus::NO_CANDIDATE;
    }
    return SessionIngressCandidate{.node_id = std::move(*selected)};
}

/* resolve the selected stable id to a single verified process. */
[[nodiscard]] inline const NodeIncarnation* find_booking_incarnation(
    const NodeId&                            node_id,
    std::span<const SessionBookingCandidate> candidates) {
    const NodeIncarnation* incarnation = nullptr;
    for (const auto& candidate : candidates) {
        if (candidate.placement.node_id != node_id) {
            continue;
        }
        if (candidate.incarnation.value.empty( ) ||
            (incarnation != nullptr && *incarnation != candidate.incarnation)) {
            return nullptr;
        }
        incarnation = &candidate.incarnation;
    }
    return incarnation;
}

}  // namespace detail

/*
 * pass an authorized connection and eligible nodes with verified incarnations.
 * omit any nodes exhausted by previous attempts in the current round.
 * use the returned record as a snapshot when dispatching or resolving ingress.
 */
template <typename Authority>
[[nodiscard]] inline SessionBookingProposalResult propose_session_booking(
    Authority& authority, const SessionId& session_id,
    SessionGeneration                        generation,
    std::span<const SessionBookingCandidate> candidates,
    const SessionReservationIdAllocator&     allocate_id) {
    auto       current  = authority.read_current(session_id, generation);
    const auto DECISION = detail::choose_booking_candidate(current, candidates);
    const auto* selected = std::get_if<SessionIngressCandidate>(&DECISION);
    if (selected == nullptr) {
        const auto* status = std::get_if<SessionIngressStatus>(&DECISION);
        if (current.has_value( ) &&
            (status == nullptr ||
             *status != SessionIngressStatus::NO_CANDIDATE)) {
            return std::move(*current);
        }
        return SessionBookingProposalStatus::NO_CANDIDATE;
    }

    const auto* incarnation =
        detail::find_booking_incarnation(selected->node_id, candidates);
    if (incarnation == nullptr) {
        return SessionBookingProposalStatus::DESTINATION_UNVERIFIED;
    }
    if (!allocate_id) {
        return SessionBookingProposalStatus::ID_UNAVAILABLE;
    }
    auto id = allocate_id( );
    if (!id.has_value( ) || id->value.empty( )) {
        return SessionBookingProposalStatus::ID_UNAVAILABLE;
    }

    const SessionReservationKey PROPOSAL{
        .session_id          = session_id,
        .session_generation  = generation,
        .serving_node_id     = selected->node_id,
        .serving_incarnation = *incarnation,
        .reservation_id      = std::move(*id),
    };
    const auto EXPECTED_REVISION =
        current.has_value( ) ? std::optional{current->revision} : std::nullopt;
    const auto COMMIT = authority.commit_booking(PROPOSAL, EXPECTED_REVISION);
    if (COMMIT == SessionBookingCommit::COMMITTED ||
        COMMIT == SessionBookingCommit::ALREADY_CURRENT ||
        COMMIT == SessionBookingCommit::STALE_REVISION) {
        current = authority.read_current(session_id, generation);
        if (current.has_value( )) {
            return std::move(*current);
        }
    }
    return COMMIT;
}

}  // namespace patchbay

#endif
