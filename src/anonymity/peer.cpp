/*
 * open incoming mix layers and queue their next hop. spend every outbound
 * send opportunity on the ready packet for that link or on fresh cover.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <patchbay/anonymity/peer.hpp>
#include <stdexcept>

namespace patchbay::anonymity {

struct Peer::Link {
    Link(Hop target, const PeerOptions& options, Clock::time_point now)
        : target(std::move(target)),
          queue(options.queue),
          pacer(options.send_interval, now) {}

    Hop       target;
    MixQueue  queue;
    SendPacer pacer;
};

Peer::Peer(KemKey key, std::span<const Hop> outbound, PeerOptions options,
           Clock::time_point now)
    : receiver(std::move(key)), delivery(options.delivery) {
    if (outbound.empty( ) != delivery) {
        throw std::invalid_argument(
            "mix forwarding peers require outbound links");
    }
    for (const auto& target : outbound) {
        if (!target.key || target.id == DELIVER || target.id == DROP ||
            !links
                 .try_emplace(target.id,
                              std::make_unique<Link>(target, options, now))
                 .second) {
            throw std::invalid_argument("invalid mix link");
        }
    }
}

Peer::~Peer( ) = default;

std::optional<Payload> Peer::receive(const Cell& cell, Clock::time_point now,
                                     std::uint64_t wall_time) {
    const auto PACKET = receiver.open(cell, wall_time);
    if (!PACKET || PACKET->next == DROP) {
        return std::nullopt;
    }
    if (PACKET->next == DELIVER && delivery) {
        return delivery_payload(*PACKET);
    }
    if (const auto LINK = links.find(PACKET->next); LINK != links.end( )) {
        // overload drops leave the link's independent send clock untouched.
        static_cast<void>(LINK->second->queue.enqueue(
            {.next_hop = PACKET->next, .bytes = PACKET->packet}, now));
    }
    return std::nullopt;
}

void Peer::poll(Clock::time_point now, std::uint64_t wall_time,
                const std::function<void(std::uint32_t, const Cell&)>& send) {
    for (const auto& [id, link] : links) {
        if (!link->pacer.take(now)) {
            continue;
        }
        if (const auto READY = link->queue.pop_ready(now)) {
            send(id, READY->bytes);
        } else {
            const Payload COVER{ };
            send(id, seal(std::span(&link->target, 1), COVER, true, wall_time));
        }
    }
}

std::optional<Clock::time_point> Peer::next_send( ) const {
    std::optional<Clock::time_point> next;
    for (const auto& [id, link] : links) {
        if (const auto DEADLINE = link->pacer.next_deadline( );
            DEADLINE && (!next || DEADLINE < next)) {
            next = DEADLINE;
        }
    }
    return next;
}

}  // namespace patchbay::anonymity
