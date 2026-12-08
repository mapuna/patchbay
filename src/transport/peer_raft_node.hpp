/*
 * run local replicas from the shard map and route commands to each key's
 * home shard. use the peer control connection for consensus and standby
 * catch-up. accept maintenance on a quorum-confirmed local leader.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_RAFT_NODE_HPP
#define PATCHBAY_TRANSPORT_PEER_RAFT_NODE_HPP

#include <chrono>
#include <filesystem>
#include <memory>
#include <optional>
#include <patchbay/cluster.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "../peer_shard_map.hpp"
#include "peer_control_node.hpp"
#include "raft_sqlite_storage.hpp"

namespace patchbay::transport {

struct PeerRaftOptions {
    NodeRegistration                    node;
    std::string                         listener;
    std::vector<PeerEndpoint>           peers;
    std::shared_ptr<const PeerShardMap> shards;
    std::filesystem::path               storage_directory;
    RaftStorageMode                     storage_mode = RaftStorageMode::REOPEN;
    SessionAdmission::Clock::duration   reservation_lifetime =
        CoreOptions::DEFAULT_RESERVATION_LIFETIME;
    std::chrono::milliseconds      rpc_timeout = std::chrono::seconds(2);
    std::optional<NodeIncarnation> replica     = std::nullopt;
    std::optional<v1::ClusterBootstrapReply> bootstrap = std::nullopt;
};

class PeerRaftNode {
public:
    PeerRaftNode(PeerRaftOptions options, const PeerTlsMaterial& tls,
                 PeerRelayOperations relays = { });
    PeerRaftNode(const PeerRaftNode&)            = delete;
    PeerRaftNode& operator=(const PeerRaftNode&) = delete;
    PeerRaftNode(PeerRaftNode&&)                 = delete;
    PeerRaftNode& operator=(PeerRaftNode&&)      = delete;
    ~PeerRaftNode( );

    [[nodiscard]] PeerControlNode&                        control( );
    [[nodiscard]] std::unique_ptr<ClientSessionAdmission> client_admission( );

    [[nodiscard]] std::optional<v1::BookingCommandResult> submit(
        const SessionId& session, const v1::BookingCommand& command);

    [[nodiscard]] std::optional<v1::SourceCommandResult> submit_source(
        const v1::SourceCommand& command);

    [[nodiscard]] std::optional<v1::SourceCommandResult> source_directory(
        std::size_t shard, std::optional<std::uint64_t> after);

    [[nodiscard]] std::optional<v1::WorkerCommandResult> submit_worker(
        const v1::WorkerCommand& command);
    [[nodiscard]] bool       refresh_workers( );
    [[nodiscard]] CoreUpdate enroll_worker(const PeerEndpoint& endpoint,
                                           std::uint64_t expected_revision);
    [[nodiscard]] CoreStatus retire_failed_worker(const NodeId&          node,
                                                  const NodeIncarnation& failed,
                                                  std::string_view evidence);
    [[nodiscard]] std::optional<ClusterAuthority> read_local_authority(
        std::size_t shard) const;
    [[nodiscard]] CoreStatus add_voter(std::size_t   shard,
                                       const NodeId& standby);
    [[nodiscard]] CoreStatus remove_voter(std::size_t   shard,
                                          const NodeId& member);
    [[nodiscard]] CoreStatus transfer_leadership(std::size_t   shard,
                                                 const NodeId& successor);

private:
    struct State;
    std::unique_ptr<State> state;
};

}  // namespace patchbay::transport

#endif
