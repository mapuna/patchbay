/*
 * implement the chat host's source adapter and hand opaque frames to
 * local viewers and patchbay relay readers. retain a reader for each
 * authorized attempt and inspect the origin before reporting inactivity.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_EXAMPLE_CHAT_MEDIA_HPP
#define PATCHBAY_EXAMPLE_CHAT_MEDIA_HPP

#include <iostream>
#include <map>
#include <patchbay/cluster.hpp>
#include <syncstream>
#include <thread>

#include "chat_feed.hpp"
#include "chat_socket.hpp"

namespace patchbay::chat {

inline const RepresentationKey CHAT_TEXT{.value = "text"};
inline constexpr std::size_t   MESSAGE_FIELDS = 3;

class FeedReader final : public ClusterRelayReader {
public:
    explicit FeedReader(std::shared_ptr<Feed> source)
        : feed(std::move(source)), cursor(feed->cursor( )) {}

    [[nodiscard]] std::optional<std::string> next(
        const ClusterRelayCancelled& cancelled) override {
        while (!cancelled( )) {
            const auto RESULT = feed->read(cursor, POLL_INTERVAL);
            if (RESULT.data) {
                return *RESULT.data;
            }
            if (RESULT.status != Feed::Status::WAITING) {
                return std::nullopt;
            }
        }
        return std::nullopt;
    }

private:
    std::shared_ptr<Feed> feed;
    std::uint64_t         cursor;
};

class Media final : public SourceAcquisitionAdapter {
public:
    explicit Media(std::string                        origin,
                   std::map<std::string, std::string> peer_origins = { })
        : origin_address(std::move(origin)),
          peer_origins(std::move(peer_origins)) {}

    [[nodiscard]] bool publisher_present(const SourceId& source) {
        auto origin = dial(origin_address);
        if (!origin || !origin->write({"PRESENCE", source.value})) {
            return false;
        }
        const auto REPLY = origin->read( );
        return REPLY && REPLY->front( ) == "PRESENT";
    }

    [[nodiscard]] UpstreamObservation acquire(
        const UpstreamAttempt& attempt) override {
        const auto& source = attempt.assignment.source_id;
        if (const auto LOCAL = lookup(source);
            LOCAL && LOCAL->attempt == attempt) {
            return LOCAL->feed->live( ) ? ready(attempt)
                                        : inspect_attempt(attempt);
        }
        auto upstream = dial(origin_address);
        if (!upstream || !upstream->write({"FOLLOW", source.value,
                                           attempt.attempt_id.value})) {
            return unknown(attempt);
        }
        const auto REPLY = upstream->read( );
        if (!REPLY) {
            return unknown(attempt);
        }
        if (REPLY->front( ) == "UNAVAILABLE") {
            return retire(attempt);
        }
        if (REPLY->size( ) != 2 || REPLY->front( ) != "FOLLOWING" ||
            REPLY->at(1) != attempt.attempt_id.value) {
            return unknown(attempt);
        }
        auto next = std::make_shared<Stream>(attempt, std::move(upstream));
        {
            const std::scoped_lock LOCK(mutex);
            streams.insert_or_assign(source, std::move(next));
        }
        return ready(attempt);
    }

    [[nodiscard]] UpstreamObservation retire(
        const UpstreamAttempt& attempt) override {
        return query(attempt, "RETIRE");
    }

    [[nodiscard]] UpstreamObservation inspect_attempt(
        const UpstreamAttempt& attempt) override {
        return query(attempt, "STATUS");
    }

    [[nodiscard]] std::shared_ptr<Feed> local(
        const StreamInstance& stream) const {
        const auto CURRENT = lookup(stream.assignment.source_id);
        if (!CURRENT || CURRENT->attempt.assignment != stream.assignment ||
            CURRENT->attempt.attempt_id.value !=
                stream.stream_instance_id.value ||
            !CURRENT->feed->live( )) {
            return nullptr;
        }
        return CURRENT->feed;
    }

    [[nodiscard]] ClusterRelayHost relay_host( ) {
        return {.allowed =
                    [this](const ClusterRelayRequest& request) {
                        return request.representation == CHAT_TEXT &&
                               local(request.stream) != nullptr;
                    },
                .open = [this](const ClusterRelayRequest& request)
                    -> std::unique_ptr<ClusterRelayReader> {
                    auto feed = local(request.stream);
                    if (!feed || request.representation != CHAT_TEXT) {
                        return nullptr;
                    }
                    std::osyncstream(std::cout)
                        << "RELAY " << request.stream.assignment.source_id.value
                        << ' ' << request.receiver.value << ' '
                        << request.stream.stream_instance_id.value << '\n'
                        << std::flush;
                    return std::make_unique<FeedReader>(std::move(feed));
                }};
    }

private:
    struct Stream {
        Stream(UpstreamAttempt identity, std::unique_ptr<Channel> upstream)
            : attempt(std::move(identity)),
              feed(std::make_shared<Feed>( )),
              pump([source = std::move(upstream),
                    target = feed](const std::stop_token& stop) {
                  while (!stop.stop_requested( ) && source->open( )) {
                      const auto FRAME = source->read(POLL_INTERVAL);
                      if (FRAME && FRAME->size( ) == MESSAGE_FIELDS &&
                          FRAME->front( ) == "MESSAGE") {
                          target->publish(encode_frame(
                              {"MESSAGE", FRAME->at(1), FRAME->at(2)}));
                      }
                  }
                  target->close( );
              }) {}
        UpstreamAttempt       attempt;
        std::shared_ptr<Feed> feed;
        std::jthread          pump;
    };

    [[nodiscard]] std::shared_ptr<Stream> lookup(const SourceId& source) const {
        const std::scoped_lock LOCK(mutex);
        const auto             FOUND = streams.find(source);
        return FOUND != streams.end( ) ? FOUND->second : nullptr;
    }

    [[nodiscard]] static UpstreamObservation unknown(
        const UpstreamAttempt& attempt) {
        return {.attempt = attempt, .outcome = UpstreamOutcomeUnknown{}};
    }

    [[nodiscard]] static UpstreamObservation ready(
        const UpstreamAttempt& attempt) {
        return {.attempt = attempt,
                .outcome = UpstreamReady{
                    .stream_instance_id = {.value = attempt.attempt_id.value}}};
    }

    [[nodiscard]] UpstreamObservation query(const UpstreamAttempt& attempt,
                                            std::string_view       action) {
        const auto OWNER = peer_origins.find(attempt.assignment.owner_id.value);
        if (!peer_origins.empty( ) && OWNER == peer_origins.end( )) {
            return unknown(attempt);
        }
        auto origin =
            dial(OWNER == peer_origins.end( ) ? origin_address : OWNER->second);
        if (!origin ||
            !origin->write({action, attempt.assignment.source_id.value,
                            attempt.attempt_id.value})) {
            return unknown(attempt);
        }
        const auto REPLY = origin->read( );
        if (!REPLY || REPLY->size( ) != 2 ||
            REPLY->at(1) != attempt.attempt_id.value) {
            return unknown(attempt);
        }
        if (REPLY->front( ) == "INACTIVE") {
            const std::scoped_lock LOCK(mutex);
            const auto FOUND = streams.find(attempt.assignment.source_id);
            if (FOUND != streams.end( ) && FOUND->second->attempt == attempt) {
                streams.erase(FOUND);
            }
            return {.attempt = attempt,
                    .outcome = UpstreamInactive{.evidence_reference =
                                                    "chat-origin-inactive"}};
        }
        return {.attempt = attempt, .outcome = UpstreamInProgress{}};
    }

    std::string                                 origin_address;
    std::map<std::string, std::string>          peer_origins;
    mutable std::mutex                          mutex;
    std::map<SourceId, std::shared_ptr<Stream>> streams;
};

}  // namespace patchbay::chat

#endif
