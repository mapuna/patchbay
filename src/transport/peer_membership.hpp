/*
 * seed the roster with bootstrap endpoints and apply committed enrollment
 * and process records. check endpoint revisions before replacing an address
 * and keep the certificate name bound to the stable node id. discovery
 * reads that identity before membership accepts a process. other operations
 * use the exact accepted incarnation, and retired incarnations stay retired.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_MEMBERSHIP_HPP
#define PATCHBAY_TRANSPORT_PEER_MEMBERSHIP_HPP

#include <algorithm>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <patchbay/core.hpp>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace patchbay::transport {

struct PeerEndpoint {
    NodeId      node;
    std::string address;
    std::string certificate_dns;
};

/* keep address and certificate fields printable on the wire. */
[[nodiscard]] inline bool valid_peer_endpoint(std::string_view node,
                                              std::string_view address,
                                              std::string_view certificate) {
    const auto PRINTABLE = [](char character) {
        return character > ' ' && character <= '~';
    };
    return !node.empty( ) && !address.empty( ) && !certificate.empty( ) &&
           certificate != "." &&
           certificate.find('*') == std::string_view::npos &&
           std::ranges::all_of(address, PRINTABLE) &&
           std::ranges::all_of(certificate, PRINTABLE);
}

/* ignore ascii case and a trailing dot when checking uniqueness. */
[[nodiscard]] inline std::string peer_certificate_key(std::string name) {
    if (name.ends_with('.')) {
        name.pop_back( );
    }
    for (auto& character : name) {
        if (character >= 'A' && character <= 'Z') {
            character = static_cast<char>(character - 'A' + 'a');
        }
    }
    return name;
}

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
    std::optional<PeerWorker> worker            = std::nullopt;
    std::uint64_t             endpoint_revision = 0;
};

class PeerMembership {
public:
    explicit PeerMembership(std::span<const PeerEndpoint> endpoints) {
        for (const auto& endpoint : endpoints) {
            if (!valid_endpoint(endpoint) ||
                insert_endpoint(endpoint, 0) != CoreStatus::APPLIED) {
                throw std::invalid_argument(
                    "invalid or duplicate peer endpoint");
            }
        }
    }

    /* apply an enrollment without changing the worker's process state. */
    [[nodiscard]] CoreStatus apply_endpoint(const PeerEndpoint& endpoint,
                                            std::uint64_t       revision) {
        if (revision == 0 || !valid_endpoint(endpoint)) {
            return CoreStatus::INVALID;
        }
        const std::scoped_lock LOCK(mutex);
        const auto             POSITION = members.find(endpoint.node);
        if (POSITION == members.end( )) {
            return insert_endpoint(endpoint, revision);
        }
        auto& member = POSITION->second;
        if (revision < member.endpoint_revision) {
            return CoreStatus::STALE_REVISION;
        }
        if (endpoint.certificate_dns != member.endpoint.certificate_dns) {
            return CoreStatus::CONFLICT;
        }
        if (revision == member.endpoint_revision) {
            return endpoint.address == member.endpoint.address
                       ? CoreStatus::UNCHANGED
                       : CoreStatus::CONFLICT;
        }
        member.endpoint.address  = endpoint.address;
        member.endpoint_revision = revision;
        return CoreStatus::APPLIED;
    }

    [[nodiscard]] std::optional<PeerMember> find(const NodeId& node) const {
        const std::scoped_lock LOCK(mutex);
        const auto             POSITION = members.find(node);
        if (POSITION == members.end( )) {
            return std::nullopt;
        }
        return PeerMember{
            .endpoint          = POSITION->second.endpoint,
            .worker            = POSITION->second.worker,
            .endpoint_revision = POSITION->second.endpoint_revision};
    }

    /* check an operator proposal against the roster's certificate bindings. */
    [[nodiscard]] CoreStatus check_endpoint(
        const PeerEndpoint& endpoint) const {
        if (!valid_endpoint(endpoint)) {
            return CoreStatus::INVALID;
        }
        const auto NAME = peer_certificate_key(endpoint.certificate_dns);
        const std::scoped_lock LOCK(mutex);
        const auto             POSITION = members.find(endpoint.node);
        const bool             CONFLICT = POSITION == members.end( )
                                              ? certificate_names.contains(NAME)
                                              : POSITION->second.endpoint.certificate_dns !=
                                        endpoint.certificate_dns;
        return CONFLICT ? CoreStatus::CONFLICT : CoreStatus::UNCHANGED;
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
        std::uint64_t             endpoint_revision = 0;
        std::optional<PeerWorker> worker            = std::nullopt;
        std::set<std::string>     retired;
    };

    [[nodiscard]] static bool valid_endpoint(const PeerEndpoint& endpoint) {
        return valid_peer_endpoint(endpoint.node.value, endpoint.address,
                                   endpoint.certificate_dns);
    }

    [[nodiscard]] CoreStatus insert_endpoint(const PeerEndpoint& endpoint,
                                             std::uint64_t       revision) {
        auto certificate = peer_certificate_key(endpoint.certificate_dns);
        const auto [NAME, INSERTED] =
            certificate_names.insert(std::move(certificate));
        if (!INSERTED) {
            return CoreStatus::CONFLICT;
        }
        try {
            if (members
                    .try_emplace(endpoint.node,
                                 Member{.endpoint          = endpoint,
                                        .endpoint_revision = revision,
                                        .retired           = {}})
                    .second) {
                return CoreStatus::APPLIED;
            }
        } catch (...) {
            certificate_names.erase(NAME);
            throw;
        }
        certificate_names.erase(NAME);
        return CoreStatus::CONFLICT;
    }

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
    std::set<std::string>    certificate_names;
};

}  // namespace patchbay::transport

#endif
