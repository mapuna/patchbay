/*
 * reuse the in-memory source lifecycle as a deterministic authority.
 * apply the exact placement chosen before consensus and record dispatch
 * before the owning process calls its upstream adapter. retain the
 * source revision returned by dispatch for the corresponding observation.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_SOURCE_AUTHORITY_STATE_HPP
#define PATCHBAY_SOURCE_AUTHORITY_STATE_HPP

#include <cstdint>
#include <mutex>
#include <patchbay/core.hpp>
#include <utility>
#include <variant>

#include "core_state.hpp"

namespace patchbay {

enum class SourceDispatchKind : std::uint8_t { ACQUIRE, RETIRE, INSPECT };

class SourceAuthorityState {
public:
    struct DirectoryItem {
        std::uint64_t        revision = 0;
        SourceDirectoryEntry entry;
    };

    struct DirectoryPage {
        std::uint64_t              cursor = 0;
        std::vector<DirectoryItem> items;
    };

    /* keep the latest record per source, ordered by its directory revision. */
    [[nodiscard]] std::optional<DirectoryPage> page(std::uint64_t after,
                                                    std::size_t   limit) const {
        const std::scoped_lock LOCK(core.state->mutex);
        if (after > core.state->directory_revision) {
            return std::nullopt;
        }
        using Entry = std::pair<const SourceId, InMemoryCore::State::Source>;
        std::map<std::uint64_t, const Entry*> ordered;
        for (const auto& item : core.state->sources) {
            if (item.second.directory_revision > after) {
                ordered.emplace(item.second.directory_revision, &item);
                if (ordered.size( ) > limit) {
                    ordered.erase(std::prev(ordered.end( )));
                }
            }
        }
        DirectoryPage result{.cursor = core.state->directory_revision,
                             .items  = {}};
        for (const auto& [revision, item] : ordered) {
            result.items.push_back(
                {.revision = revision,
                 .entry    = {.id     = item->first,
                              .source = item->second.snapshot}});
        }
        return result;
    }

    struct Checkpoint {
        std::map<SourceId, InMemoryCore::State::Source> sources;
        std::uint64_t                                   directory_revision = 0;
        std::set<std::string>                           attempt_ids;
    };

    [[nodiscard]] Checkpoint checkpoint( ) const {
        const std::scoped_lock LOCK(core.state->mutex);
        return {.sources            = core.state->sources,
                .directory_revision = core.state->directory_revision,
                .attempt_ids        = core.state->attempt_ids};
    }

    void restore(Checkpoint saved) {
        const std::scoped_lock LOCK(core.state->mutex);
        core.state->sources            = std::move(saved.sources);
        core.state->directory_revision = saved.directory_revision;
        core.state->attempt_ids        = std::move(saved.attempt_ids);
    }

    explicit SourceAuthorityState(CoreOptions options)
        : core(std::move(options)) {}

    [[nodiscard]] InMemoryCore&       sources( ) { return core; }
    [[nodiscard]] const InMemoryCore& sources( ) const { return core; }

    [[nodiscard]] CoreUpdate assign(const SourceId& id, std::uint64_t expected,
                                    const NodeId&          owner,
                                    const NodeIncarnation& incarnation) {
        const std::scoped_lock LOCK(core.state->mutex);
        const auto             ITEM = core.state->sources.find(id);
        if (ITEM == core.state->sources.end( ) ||
            ITEM->second.snapshot.removed) {
            return {.status = CoreStatus::UNAVAILABLE};
        }
        auto&       source   = ITEM->second;
        const auto& snapshot = source.snapshot;
        if (snapshot.revision != expected) {
            return {.status   = CoreStatus::STALE_REVISION,
                    .revision = snapshot.revision};
        }
        if (owner.value.empty( ) || incarnation.value.empty( )) {
            return {.status   = CoreStatus::INVALID,
                    .revision = snapshot.revision};
        }
        if (snapshot.removal_pending) {
            return {.status = CoreStatus::BUSY, .revision = snapshot.revision};
        }
        return core.state->assign_source(id, source, owner, incarnation);
    }

    [[nodiscard]] CoreUpdate begin_dispatch(const UpstreamAttempt& attempt,
                                            std::uint64_t          expected,
                                            SourceDispatchKind     operation) {
        const std::scoped_lock LOCK(core.state->mutex);
        const auto             ITEM =
            core.state->sources.find(attempt.assignment.source_id);
        if (ITEM == core.state->sources.end( ) ||
            ITEM->second.snapshot.attempt != attempt) {
            return {.status = CoreStatus::UNAVAILABLE};
        }
        auto&       source   = ITEM->second;
        const auto& snapshot = source.snapshot;
        if (snapshot.revision != expected) {
            return {.status   = CoreStatus::STALE_REVISION,
                    .revision = snapshot.revision};
        }
        const bool INACTIVE =
            snapshot.observation && std::holds_alternative<UpstreamInactive>(
                                        snapshot.observation->outcome);
        if (INACTIVE ||
            (operation != SourceDispatchKind::INSPECT &&
             snapshot.retiring != (operation == SourceDispatchKind::RETIRE))) {
            return {.status = CoreStatus::BUSY, .revision = snapshot.revision};
        }
        if (core.state->source_revision_exhausted( )) {
            return {.status   = CoreStatus::REVISION_EXHAUSTED,
                    .revision = snapshot.revision};
        }
        return {.status   = CoreStatus::APPLIED,
                .revision = core.state->advance_source_revision(source)};
    }

private:
    InMemoryCore core;
};

}  // namespace patchbay

#endif
