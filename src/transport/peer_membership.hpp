/*
 * retain the bootstrap endpoints and apply committed worker membership in
 * revision order. discovery reads the configured identity before membership
 * accepts a process. other operations use the exact accepted incarnation.
 * remember retired incarnations so a delayed decision cannot reactivate one.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_MEMBERSHIP_HPP
#define PATCHBAY_TRANSPORT_PEER_MEMBERSHIP_HPP

#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <patchbay/core.hpp>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace patchbay::transport {

struct PeerEndpoint {
    NodeId      node;
    std::string address;
    std::string certificate_dns;
};

enum class PeerWorkerState : std::uint8_t { ACTIVE, DRAINING, LEFT };

/*
 * this is one authority decision for a stable node. revisions start at one
 * and increase for that node, including across process replacements.
 */
struct PeerWorker {
    NodeIncarnation incarnation;
    std::uint64_t   revision = 0;
    PeerWorkerState state    = PeerWorkerState::ACTIVE;

    bool operator==(const PeerWorker&) const = default;
};

struct PeerMember {
    PeerEndpoint              endpoint;
    std::optional<PeerWorker> worker = std::nullopt;
};

class PeerMembership {
public:
    explicit PeerMembership(std::span<const PeerEndpoint> endpoints) {
        std::set<std::string> names;
        for (const auto& endpoint : endpoints) {
            if (endpoint.node.value.empty( ) || endpoint.address.empty( ) ||
                endpoint.certificate_dns.empty( ) ||
                !names.insert(endpoint.certificate_dns).second ||
                !members
                     .try_emplace(endpoint.node, Member{.endpoint = endpoint})
                     .second) {
                throw std::invalid_argument(
                    "invalid or duplicate peer endpoint");
            }
        }
    }

    [[nodiscard]] std::optional<PeerMember> find(const NodeId& node) const {
        const std::scoped_lock LOCK(mutex);
        const auto             POSITION = members.find(node);
        if (POSITION == members.end( )) {
            return std::nullopt;
        }
        return PeerMember{.endpoint = POSITION->second.endpoint,
                          .worker   = POSITION->second.worker};
    }

    [[nodiscard]] std::vector<std::pair<PeerEndpoint, PeerWorker>>
    active_workers( ) const {
        const std::scoped_lock                           LOCK(mutex);
        std::vector<std::pair<PeerEndpoint, PeerWorker>> result;
        for (const auto& [node, member] : members) {
            if (member.worker &&
                member.worker->state == PeerWorkerState::ACTIVE) {
                result.emplace_back(member.endpoint, *member.worker);
            }
        }
        return result;
    }

    /*
     * apply a committed decision. a replacement requires the old process to
     * be explicitly retired by the authority before it can be accepted here.
     */
    [[nodiscard]] CoreStatus apply(const NodeId& node, PeerWorker worker) {
        if (worker.revision == 0 || worker.incarnation.value.empty( ) ||
            !valid_state(worker.state)) {
            return CoreStatus::INVALID;
        }
        const std::scoped_lock LOCK(mutex);
        const auto             POSITION = members.find(node);
        if (POSITION == members.end( )) {
            return CoreStatus::INVALID;
        }
        auto& member = POSITION->second;
        if (member.worker && worker.revision <= member.worker->revision) {
            if (worker.revision != member.worker->revision) {
                return CoreStatus::STALE_REVISION;
            }
            return *member.worker == worker ? CoreStatus::UNCHANGED
                                            : CoreStatus::CONFLICT;
        }
        if (!permits_transition(member, worker)) {
            return CoreStatus::CONFLICT;
        }
        if (worker.state == PeerWorkerState::LEFT) {
            member.retired.insert(worker.incarnation.value);
        }
        member.worker = std::move(worker);
        return CoreStatus::APPLIED;
    }

private:
    struct Member {
        PeerEndpoint              endpoint;
        std::optional<PeerWorker> worker = std::nullopt;
        std::set<std::string>     retired;
    };

    [[nodiscard]] static bool valid_state(PeerWorkerState state) {
        return state == PeerWorkerState::ACTIVE ||
               state == PeerWorkerState::DRAINING ||
               state == PeerWorkerState::LEFT;
    }

    [[nodiscard]] static bool permits_transition(const Member&     member,
                                                 const PeerWorker& next) {
        if (!member.worker) {
            return next.state == PeerWorkerState::ACTIVE;
        }
        const auto& current = *member.worker;
        if (next.incarnation != current.incarnation) {
            return current.state == PeerWorkerState::LEFT &&
                   next.state == PeerWorkerState::ACTIVE &&
                   !member.retired.contains(next.incarnation.value);
        }
        return static_cast<std::uint8_t>(next.state) >=
               static_cast<std::uint8_t>(current.state);
    }

    mutable std::mutex       mutex;
    std::map<NodeId, Member> members;
};

}  // namespace patchbay::transport

#endif
