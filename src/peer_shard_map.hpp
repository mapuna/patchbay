/*
 * choose a fixed home shard for a source or session. hash the namespace
 * byte and the identifier bytes with 64-bit fnv-1a. keep the configured
 * initial and standby replica identities with each shard. the committed
 * voter configuration can change while the hash inputs stay fixed.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_PEER_SHARD_MAP_HPP
#define PATCHBAY_PEER_SHARD_MAP_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <patchbay/identifiers.hpp>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace patchbay {

struct PeerShardVoter {
    NodeId       node;
    std::int32_t voter_id = 0;
    bool         standby  = false;
};

using PeerShardVoters = std::vector<PeerShardVoter>;

class PeerShardMap {
public:
    PeerShardMap(std::string cluster_id, std::vector<PeerShardVoters> voters)
        : cluster(std::move(cluster_id)), shards(std::move(voters)) {
        if (cluster.empty( ) || shards.empty( )) {
            throw std::invalid_argument(
                "peer shards require cluster and voter configurations");
        }
        for (const auto& shard : shards) {
            if (std::ranges::all_of(shard, &PeerShardVoter::standby)) {
                throw std::invalid_argument(
                    "peer shard requires at least one voter");
            }
            std::set<NodeId>       nodes;
            std::set<std::int32_t> ids;
            for (const auto& voter : shard) {
                if (voter.node.value.empty( ) || voter.voter_id <= 0 ||
                    !nodes.insert(voter.node).second ||
                    !ids.insert(voter.voter_id).second) {
                    throw std::invalid_argument(
                        "invalid or duplicate shard voter");
                }
            }
        }
    }

    [[nodiscard]] const std::string& cluster_id( ) const { return cluster; }

    [[nodiscard]] std::size_t size( ) const { return shards.size( ); }

    [[nodiscard]] std::size_t shard(const SourceId& source) const {
        return hash(SOURCE_PREFIX, source.value) % shards.size( );
    }

    [[nodiscard]] std::size_t shard(const SessionId& session) const {
        return hash(SESSION_PREFIX, session.value) % shards.size( );
    }

    [[nodiscard]] std::size_t request_shard(std::string_view request) const {
        return hash(REQUEST_PREFIX, request) % shards.size( );
    }

    [[nodiscard]] std::span<const PeerShardVoter> voters(
        std::size_t index) const {
        return shards.at(index);
    }

private:
    static constexpr std::uint8_t      SOURCE_PREFIX  = 1;
    static constexpr std::uint8_t      SESSION_PREFIX = 2;
    static constexpr std::uint8_t      REQUEST_PREFIX = 3;
    [[nodiscard]] static std::uint64_t hash(std::uint8_t     name_space,
                                            std::string_view key) {
        constexpr std::uint64_t OFFSET = 14695981039346656037ULL;
        constexpr std::uint64_t PRIME  = 1099511628211ULL;
        std::uint64_t           result = (OFFSET ^ name_space) * PRIME;
        for (const auto BYTE : key) {
            result = (result ^ static_cast<unsigned char>(BYTE)) * PRIME;
        }
        return result;
    }

    std::string                  cluster;
    std::vector<PeerShardVoters> shards;
};

}  // namespace patchbay

#endif
