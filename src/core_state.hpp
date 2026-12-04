/*
 * hold the shared state for the in-memory core. serialize membership,
 * ownership, client requests, and subscription changes. keep source
 * generations and used identities after retirement for delayed requests.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_CORE_STATE_HPP
#define PATCHBAY_CORE_STATE_HPP

#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <patchbay/core.hpp>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "session_admission.hpp"
#include "session_booking_authority.hpp"
#include "session_reservation.hpp"

namespace patchbay {

struct InMemoryCore::State {
    struct Member {
        NodeRegistration                  registration;
        std::shared_ptr<SessionAdmission> admission;
        bool                              draining = false;
    };

    struct Source {
        SourceSnapshot                  snapshot;
        std::uint64_t                   directory_revision = 0;
        bool                            dispatching        = false;
        OwnershipGeneration             last_generation{ };
        std::optional<StreamInstanceId> attempt_stream = std::nullopt;
        std::set<std::string>           stream_ids;

        void tombstone( ) {
            snapshot = SourceSnapshot{.revision   = snapshot.revision,
                                      .definition = { },
                                      .removed    = true};
            attempt_stream.reset( );
        }
    };

    struct Request {
        ClientSessionIdentity                 connection;
        std::optional<std::vector<NodeId>>    eligible_nodes = std::nullopt;
        std::optional<SessionAdmissionTicket> ticket         = std::nullopt;
        bool                                  exhausted      = false;

        [[nodiscard]] bool allows(const NodeId& node) const;
    };

    struct BoundConnection {
        SessionAdmissionTicket          ticket;
        std::uint64_t                   revision = 0;
        std::vector<SubscriptionTarget> desired;
    };

    struct AdmissionService;
    struct Binding;

    explicit State(CoreOptions core_options)
        : options(std::move(core_options)) {}

    /* find the exact process while the state is locked. */
    [[nodiscard]] Member* find_node(const NodeId&          node,
                                    const NodeIncarnation& incarnation) {
        const auto POSITION = members.find(node);
        if (POSITION == members.end( ) ||
            POSITION->second.registration.incarnation != incarnation) {
            return nullptr;
        }
        return &POSITION->second;
    }

    [[nodiscard]] BoundConnection* find_connection(
        const SessionAdmissionTicket& ticket) {
        const auto POSITION = connections.find(ticket.reservation_id);
        if (POSITION == connections.end( ) ||
            POSITION->second.ticket != ticket) {
            return nullptr;
        }
        return &POSITION->second;
    }

    [[nodiscard]] std::size_t source_count(const NodeRegistration& node) const {
        std::size_t count = 0;
        for (const auto& entry : sources) {
            const auto& assignment = entry.second.snapshot.assignment;
            if (assignment.has_value( ) &&
                assignment->owner_id == node.node_id &&
                assignment->owner_incarnation == node.incarnation) {
                ++count;
            }
        }
        return count;
    }

    [[nodiscard]] SubscriptionRoute route_for(
        const NodeId& node, const NodeIncarnation& incarnation,
        const SubscriptionTarget& target) const;

    [[nodiscard]] bool source_revision_exhausted( ) const {
        return directory_revision == MAX_REVISION;
    }

    [[nodiscard]] std::uint64_t advance_source_revision(Source& source) {
        source.directory_revision = ++directory_revision;
        return ++source.snapshot.revision;
    }

    [[nodiscard]] static CoreStatus remember_ready(Source&              source,
                                                   const UpstreamReady& ready);

    [[nodiscard]] static CoreStatus apply_source_observation(
        Source& source, const UpstreamObservation& observation);

    enum class SourceOperation : std::uint8_t { ACQUIRE, RETIRE, INSPECT };

    [[nodiscard]] std::optional<UpstreamObservation> dispatch_source(
        SourceAcquisitionAdapter& adapter, const NodeId& node,
        const NodeIncarnation& incarnation, const UpstreamAttempt& attempt,
        SourceOperation operation);

    static constexpr auto MAX_REVISION =
        (std::numeric_limits<std::uint64_t>::max)( );

    std::mutex               mutex;
    CoreOptions              options;
    std::map<NodeId, Member> members;
    std::map<std::pair<NodeId, std::string>, std::shared_ptr<SessionAdmission>>
                                           retired_nodes;
    std::map<SourceId, Source>             sources;
    std::uint64_t                          directory_revision = 0;
    std::set<std::string>                  attempt_ids;
    LocalSessionBookingAuthority           authority;
    std::map<std::string, Request>         requests;
    std::map<std::string, BoundConnection> connections;
    std::uint64_t                          last_reservation_id = 0;
};

[[nodiscard]] inline CoreUpdate core_update(CoreStatus    status,
                                            std::uint64_t revision = 0) {
    return {.status = status, .revision = revision};
}

[[nodiscard]] inline SessionAdmissionTicket admission_ticket(
    const SessionReservationKey& key, const std::string& cluster_id) {
    return {
        .connection          = {.session_id = key.session_id,
                                .generation = key.session_generation},
        .serving_node_id     = key.serving_node_id,
        .serving_incarnation = key.serving_incarnation,
        .reservation_id      = key.reservation_id.value,
        .cluster_id          = cluster_id,
    };
}

[[nodiscard]] inline SessionReservationKey reservation_key(
    const SessionAdmissionTicket& ticket) {
    return {
        .session_id          = ticket.connection.session_id,
        .session_generation  = ticket.connection.generation,
        .serving_node_id     = ticket.serving_node_id,
        .serving_incarnation = ticket.serving_incarnation,
        .reservation_id      = {.value = ticket.reservation_id},
    };
}

}  // namespace patchbay

#endif
