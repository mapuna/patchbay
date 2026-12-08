/*
 * compose a peer listener, configured dialers, membership, and the local
 * destination table. report discovered incarnations for the authority to
 * consider. use committed membership when dispatching existing bookings and
 * use active workers and current load when proposing new ones. retain each
 * dialer across a call and keep consensus endpoints on the voter roster.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_CONTROL_NODE_HPP
#define PATCHBAY_TRANSPORT_PEER_CONTROL_NODE_HPP

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <patchbay/core.hpp>
#include <span>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

#include "../session_booking_proposal.hpp"
#include "peer_control_service.hpp"
#include "peer_control_transport.hpp"
#include "peer_membership.hpp"

namespace patchbay::transport {

using PeerBookingAuthorizer = std::function<PeerBookingAccess(
    PeerBookingOperation, const NodeId&, const NodeIncarnation&,
    const SessionReservationKey&)>;

struct PeerControlOptions {
    NodeRegistration                  node;
    std::string                       listener;
    std::span<const PeerEndpoint>     endpoints;
    SessionAdmission::Clock::duration reservation_lifetime;
    std::chrono::milliseconds         rpc_timeout;
    std::optional<NodeIncarnation>    replica = std::nullopt;
};

class PeerControlNode {
public:
    PeerControlNode(PeerControlOptions options, const PeerTlsMaterial& tls,
                    PeerBookingAuthorizer   authorize_booking,
                    PeerRelayOperations     relays    = { },
                    PeerAuthorityOperations authority = { });

    [[nodiscard]] int port( ) const { return listener->port( ); }
    void              shutdown( ) { listener.reset( ); }

    /* discovery leaves the worker list unchanged. */
    [[nodiscard]] std::optional<NodeIncarnation> discover(
        const NodeId& node) const;

    [[nodiscard]] CoreStatus apply_worker(const NodeId& node,
                                          PeerWorker    worker);
    [[nodiscard]] CoreStatus apply_worker_endpoint(const PeerEndpoint& endpoint,
                                                   std::uint64_t revision) {
        return membership.apply_endpoint(endpoint, revision);
    }
    [[nodiscard]] CoreStatus check_worker_endpoint(
        const PeerEndpoint& endpoint) const {
        return membership.check_endpoint(endpoint);
    }
    [[nodiscard]] CoreStatus apply_voter(const NodeId& node, PeerWorker voter) {
        return voters.apply(node, std::move(voter));
    }
    [[nodiscard]] bool local_is_voter( ) const;

    [[nodiscard]] std::optional<PeerMember> member(const NodeId& node) const {
        return membership.find(node);
    }

    [[nodiscard]] std::vector<SessionBookingCandidate> session_candidates(
        std::optional<std::span<const NodeId>> eligible = std::nullopt);
    [[nodiscard]] std::vector<NodeId> active_workers( ) const;

    [[nodiscard]] std::optional<SessionBookingReserveEndpoint> booking_endpoint(
        const SessionReservationKey& key);

    [[nodiscard]] SessionBookingInspection inspect(
        const SessionReservationKey& key);

    [[nodiscard]] SessionBookingInspection cancel(
        const SessionReservationKey& key);

    [[nodiscard]] PeerRelayResult relay(const PeerFeedKey&     key,
                                        const PeerRelaySink&   sink,
                                        const std::stop_token& stop) const;

    [[nodiscard]] std::optional<v1::RaftExchangeReply> exchange(
        const NodeId& peer, v1::RaftExchange request,
        std::chrono::milliseconds deadline) const;

    [[nodiscard]] std::optional<v1::BookingCommandResult> submit(
        const NodeId& peer, std::uint64_t shard,
        const v1::BookingCommand& command) const;

    /* the destination's host binds through the same table used by the rpcs. */
    [[nodiscard]] SessionAdmission& destination( ) { return admission; }

private:
    using Dialer = std::shared_ptr<const PeerControlClient>;

    struct WorkerDialer {
        std::string address;
        Dialer      client;
    };

    void configure_dialers(std::span<const PeerEndpoint> endpoints);
    [[nodiscard]] Dialer make_dialer(const PeerEndpoint& endpoint) const;

    [[nodiscard]] bool   current(const NodeId&          node,
                                 const NodeIncarnation& incarnation) const;
    [[nodiscard]] Dialer worker_dialer(const NodeId& node) const;
    [[nodiscard]] Dialer authority_dialer(const NodeId& node) const;
    [[nodiscard]] std::optional<PeerControlMember> service_member(
        const NodeId& node) const;
    [[nodiscard]] static std::optional<PeerControlMember> accepted_member(
        const PeerMembership& roster, const NodeId& node);
    [[nodiscard]] PeerAuthorityOperations voter_policy(
        PeerAuthorityOperations authority);
    [[nodiscard]] SessionBookingInspection local_observation(
        const SessionReservationKey& key);

    NodeRegistration                          local;
    NodeIncarnation                           replica_incarnation;
    PeerMembership                            membership;
    PeerMembership                            voters;
    SessionAdmission                          admission;
    std::mutex                                local_updates;
    PeerBookingAuthorizer                     authorizer;
    PeerControlService                        service;
    std::shared_ptr<grpc::ChannelCredentials> dialer_credentials;
    std::chrono::milliseconds                 rpc_timeout;
    std::map<NodeId, Dialer>                  authority_dialers;
    mutable std::mutex                        dialer_mutex;
    mutable std::map<NodeId, WorkerDialer>    worker_dialers;
    std::unique_ptr<PeerControlListener>      listener;
};

}  // namespace patchbay::transport

#endif
