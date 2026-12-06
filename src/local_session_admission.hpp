/*
 * admit one client session through the local booking authority. propose a
 * key, send it to the authenticated destination, and route only after its
 * reply is recorded. remove destinations after definitive failures during
 * the current round. return the original key when delivery or recording is
 * uncertain so the caller can reconcile that booking.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_LOCAL_SESSION_ADMISSION_HPP
#define PATCHBAY_LOCAL_SESSION_ADMISSION_HPP

#include <algorithm>
#include <cstdint>
#include <functional>
#include <optional>
#include <patchbay/identifiers.hpp>
#include <patchbay/subscription.hpp>
#include <span>
#include <utility>
#include <variant>
#include <vector>

#include "session_booking_authority.hpp"
#include "session_booking_proposal.hpp"
#include "session_booking_record.hpp"
#include "session_booking_recovery.hpp"
#include "session_ingress.hpp"
#include "session_reservation.hpp"

namespace patchbay {

using SessionBookingEndpointLookup =
    std::function<std::optional<SessionBookingReserveEndpoint>(
        const SessionReservationKey&)>;

struct LocalSessionAdmissionOperations {
    SessionReservationIdAllocator allocate_id;
    SessionBookingEndpointLookup  find_endpoint;
};

struct LocalSessionAdmissionUnresolved {
    SessionReservationKey reservation;
    std::variant<SessionBookingRecoveryStatus, SessionBookingUpdate> reason;
};

using LocalSessionAdmissionResult =
    std::variant<SessionIngressStatus, SessionIngressRoute,
                 LocalSessionAdmissionUnresolved, SessionBookingProposalStatus,
                 SessionBookingCommit>;

namespace detail {

[[nodiscard]] inline SessionBookingRecoveryResult deliver_local_booking(
    const SessionReservationKey&        key,
    const SessionBookingEndpointLookup& find_endpoint,
    const SessionBookingRead& read, const SessionBookingSubmit& submit) {
    const auto ENDPOINT =
        [&]( ) -> std::optional<SessionBookingReserveEndpoint> {
        try {
            return find_endpoint(key);
        } catch (...) {
            return std::nullopt;
        }
    }( );
    if (!ENDPOINT.has_value( )) {
        return SessionBookingRecoveryStatus::UNRESOLVED;
    }
    return dispatch_session_booking(key, read, submit, *ENDPOINT);
}

/* an empty result means this booking can give way to another candidate. */
[[nodiscard]] inline std::optional<LocalSessionAdmissionResult>
finish_local_booking(SessionBookingRecord&               record,
                     const SessionBookingEndpointLookup& find_endpoint,
                     const SessionBookingRead&           read,
                     const SessionBookingSubmit&         submit) {
    if (!record.result.has_value( )) {
        auto delivery =
            deliver_local_booking(record.key, find_endpoint, read, submit);
        if (auto* committed = std::get_if<SessionBookingRecord>(&delivery)) {
            record = std::move(*committed);
        } else if (const auto* status =
                       std::get_if<SessionBookingRecoveryStatus>(&delivery)) {
            return LocalSessionAdmissionUnresolved{.reservation = record.key,
                                                   .reason      = *status};
        } else {
            return LocalSessionAdmissionUnresolved{
                .reservation = record.key,
                .reason      = std::get<SessionBookingUpdate>(delivery),
            };
        }
    }

    auto ingress =
        resolve_session_ingress(record.key, record.recorded_reply( ), { });
    if (auto* route = std::get_if<SessionIngressRoute>(&ingress)) {
        return std::move(*route);
    }
    const auto STATUS = std::get<SessionIngressStatus>(ingress);
    if (STATUS == SessionIngressStatus::NO_CANDIDATE) {
        return std::nullopt;
    }
    if (STATUS == SessionIngressStatus::RECONCILE) {
        return LocalSessionAdmissionUnresolved{
            .reservation = record.key,
            .reason      = SessionBookingRecoveryStatus::UNRESOLVED,
        };
    }
    return STATUS;
}

}  // namespace detail

/* the caller authorizes the connection and supplies a round of eligible nodes.
 */
template <typename Authority>
[[nodiscard]] inline LocalSessionAdmissionResult admit_local_session(
    Authority& authority, const SessionId& session_id,
    SessionGeneration                        generation,
    std::span<const SessionBookingCandidate> candidates,
    const LocalSessionAdmissionOperations&   operations) {
    const SessionBookingRead READ = [&authority](const SessionId&  id,
                                                 SessionGeneration requested) {
        return authority.read_current(id, requested);
    };
    const SessionBookingSubmit SUBMIT =
        [&authority](const SessionReservationKey& key, std::uint64_t revision,
                     const SessionBookingInspection& reply) {
            return authority.submit_reply(key, revision, reply);
        };

    std::vector<SessionBookingCandidate> remaining(candidates.begin( ),
                                                   candidates.end( ));
    auto record = authority.read_current(session_id, generation);
    for (;;) {
        if (record.has_value( )) {
            auto finished = detail::finish_local_booking(
                *record, operations.find_endpoint, READ, SUBMIT);
            if (finished.has_value( )) {
                return std::move(*finished);
            }
            std::erase_if(remaining,
                          [&record](const SessionBookingCandidate& candidate) {
                              return candidate.placement.node_id ==
                                     record->key.serving_node_id;
                          });
        }

        if (remaining.empty( )) {
            return SessionIngressStatus::NO_CANDIDATE;
        }
        auto proposal =
            propose_session_booking(authority, session_id, generation,
                                    remaining, operations.allocate_id);
        if (auto* committed = std::get_if<SessionBookingRecord>(&proposal)) {
            if (!std::ranges::any_of(
                    remaining,
                    [committed](const SessionBookingCandidate& candidate) {
                        return candidate.placement.node_id ==
                                   committed->key.serving_node_id &&
                               candidate.incarnation ==
                                   committed->key.serving_incarnation;
                    })) {
                return LocalSessionAdmissionUnresolved{
                    .reservation = std::move(committed->key),
                    .reason = SessionBookingRecoveryStatus::BOOKING_CHANGED,
                };
            }
            record = std::move(*committed);
        } else if (const auto* status =
                       std::get_if<SessionBookingProposalStatus>(&proposal)) {
            return *status == SessionBookingProposalStatus::NO_CANDIDATE
                       ? LocalSessionAdmissionResult{SessionIngressStatus::
                                                         NO_CANDIDATE}
                       : LocalSessionAdmissionResult{*status};
        } else {
            return std::get<SessionBookingCommit>(proposal);
        }
    }
}

}  // namespace patchbay

#endif
