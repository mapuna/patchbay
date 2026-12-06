/*
 * create the host's session admission interface for an active peer runtime.
 * use the session shard for bookings and a separate request key for retry
 * identity. use the same local table for binding and incoming reserve rpcs.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_SESSION_ADMISSION_HPP
#define PATCHBAY_TRANSPORT_PEER_SESSION_ADMISSION_HPP

#include <memory>
#include <patchbay/client_admission.hpp>
#include <patchbay/core.hpp>

namespace patchbay::transport {

class PeerRaftNode;

[[nodiscard]] std::unique_ptr<ClientSessionAdmission>
make_peer_client_admission(PeerRaftNode& node, const NodeRegistration& local);

}  // namespace patchbay::transport

#endif
