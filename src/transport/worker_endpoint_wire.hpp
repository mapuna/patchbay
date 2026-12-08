/*
 * carry a worker endpoint between the replicated directory, peer roster,
 * and seed reply. preserve its stable node id, dial address, and exact
 * certificate name. the authority and roster validate the record on use.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_WORKER_ENDPOINT_WIRE_HPP
#define PATCHBAY_TRANSPORT_WORKER_ENDPOINT_WIRE_HPP

#include "peer_control.pb.h"
#include "peer_membership.hpp"

namespace patchbay::transport {

[[nodiscard]] inline v1::WorkerEndpoint encode_worker_endpoint(
    const PeerEndpoint& endpoint) {
    v1::WorkerEndpoint wire;
    wire.set_node_id(endpoint.node.value);
    wire.set_address(endpoint.address);
    wire.set_certificate_dns(endpoint.certificate_dns);
    return wire;
}

[[nodiscard]] inline PeerEndpoint decode_worker_endpoint(
    const v1::WorkerEndpoint& wire) {
    return {.node            = {.value = wire.node_id( )},
            .address         = wire.address( ),
            .certificate_dns = wire.certificate_dns( )};
}

}  // namespace patchbay::transport

#endif
