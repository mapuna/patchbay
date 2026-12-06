/*
 * define how a peer relay reads opaque chunks from the host and delivers
 * them to the receiving process. the owner opens a reader for an existing
 * stream. each pull observes cancellation and each write provides
 * backpressure before the owner pulls the next chunk.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_PEER_RELAY_IO_HPP
#define PATCHBAY_TRANSPORT_PEER_RELAY_IO_HPP

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "../peer_feed_key.hpp"

namespace patchbay::transport {

using PeerRelayCancelled = std::function<bool( )>;

class PeerRelayReader {
public:
    PeerRelayReader(const PeerRelayReader&)            = delete;
    PeerRelayReader& operator=(const PeerRelayReader&) = delete;
    PeerRelayReader(PeerRelayReader&&)                 = delete;
    PeerRelayReader& operator=(PeerRelayReader&&)      = delete;
    virtual ~PeerRelayReader( )                        = default;

    /* return no chunk on end. a blocked read must observe the callback. */
    [[nodiscard]] virtual std::optional<std::string> next(
        const PeerRelayCancelled& cancelled) = 0;

protected:
    PeerRelayReader( ) = default;
};

struct PeerRelayOperations {
    // check the owner's current stream and authorization for this exact key.
    std::function<bool(const PeerFeedKey&)>                             allowed;
    std::function<std::unique_ptr<PeerRelayReader>(const PeerFeedKey&)> open;
};

/* the view is valid only while the callback runs. false ends the relay. */
using PeerRelaySink = std::function<bool(std::string_view)>;

enum class PeerRelayResult : std::uint8_t { ENDED, STOPPED, UNAVAILABLE };

}  // namespace patchbay::transport

#endif
