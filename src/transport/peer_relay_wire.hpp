/*
 * translate the identity of an existing peer relay between protobuf and the
 * local subscription graph. preserve the owner, receiving process, stream,
 * and representation in the first frame so the receiver knows what it is
 * reading before any payload is delivered.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_RELAY_WIRE_HPP
#define PATCHBAY_TRANSPORT_PEER_RELAY_WIRE_HPP

#include <cstddef>
#include <optional>

#include "../peer_feed_key.hpp"
#include "peer_control.pb.h"

namespace patchbay::transport {

inline constexpr std::size_t MAX_RELAY_CHUNK_BYTES = 65'536;

[[nodiscard]] inline v1::RelayKey encode_relay_key(const PeerFeedKey& key) {
    v1::RelayKey result;
    const auto&  assignment = key.stream.assignment;
    result.set_source_id(assignment.source_id.value);
    result.mutable_owner( )->set_node_id(assignment.owner_id.value);
    result.mutable_owner( )->set_incarnation(
        assignment.owner_incarnation.value);
    result.set_ownership_generation(assignment.generation.value);
    result.set_stream_instance_id(key.stream.stream_instance_id.value);
    result.set_representation(key.representation_key.value);
    result.mutable_receiver( )->set_node_id(key.serving_node_id.value);
    result.mutable_receiver( )->set_incarnation(key.serving_incarnation.value);
    return result;
}

[[nodiscard]] inline std::optional<PeerFeedKey> decode_relay_key(
    const v1::RelayKey& message) {
    if (message.source_id( ).empty( ) || !message.has_ownership_generation( ) ||
        message.owner( ).node_id( ).empty( ) ||
        message.owner( ).incarnation( ).empty( ) ||
        message.stream_instance_id( ).empty( ) ||
        message.representation( ).empty( ) ||
        message.receiver( ).node_id( ).empty( ) ||
        message.receiver( ).incarnation( ).empty( ) ||
        message.receiver( ).node_id( ) == message.owner( ).node_id( )) {
        return std::nullopt;
    }
    return PeerFeedKey{
        .stream =
            {
                .assignment =
                    {
                        .source_id = {.value = message.source_id( )},
                        .owner_id  = {.value = message.owner( ).node_id( )},
                        .owner_incarnation =
                            {.value = message.owner( ).incarnation( )},
                        .generation = {.value =
                                           message.ownership_generation( )},
                    },
                .stream_instance_id = {.value = message.stream_instance_id( )},
            },
        .representation_key  = {.value = message.representation( )},
        .serving_node_id     = {.value = message.receiver( ).node_id( )},
        .serving_incarnation = {.value = message.receiver( ).incarnation( )},
    };
}

}  // namespace patchbay::transport

#endif
