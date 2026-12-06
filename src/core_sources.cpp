/*
 * apply source ownership and upstream attempt changes in the in-memory
 * core. choose among eligible nodes by source count and retain generations
 * across removal. publish observations only for the exact authorized
 * attempt, and require evidence of inactivity before replacing it.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <patchbay/core.hpp>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "core_state.hpp"
#include "count_placement.hpp"
#include "source_acquisition_dispatch.hpp"

namespace patchbay {

namespace {

[[nodiscard]] bool is_inactive(const SourceSnapshot& snapshot) {
    return snapshot.observation.has_value( ) &&
           std::holds_alternative<UpstreamInactive>(
               snapshot.observation->outcome);
}

[[nodiscard]] bool has_outstanding_attempt(const SourceSnapshot& snapshot) {
    return snapshot.attempt.has_value( ) && !is_inactive(snapshot);
}

[[nodiscard]] bool exact_owner(const UpstreamAttempt& attempt,
                               const NodeId&          node,
                               const NodeIncarnation& incarnation) {
    return attempt.assignment.owner_id == node &&
           attempt.assignment.owner_incarnation == incarnation;
}

[[nodiscard]] bool same_outcome(const UpstreamOutcome& previous,
                                const UpstreamOutcome& next) {
    if (previous.index( ) != next.index( )) {
        return false;
    }
    if (const auto* ready = std::get_if<UpstreamReady>(&previous)) {
        return ready->stream_instance_id ==
               std::get<UpstreamReady>(next).stream_instance_id;
    }
    if (const auto* inactive = std::get_if<UpstreamInactive>(&previous)) {
        return inactive->evidence_reference ==
               std::get<UpstreamInactive>(next).evidence_reference;
    }
    return true;
}

}  // namespace

CoreUpdate InMemoryCore::register_source(
    const SourceId& id, std::string definition,
    std::optional<std::uint64_t> tombstone_revision) {
    if (id.value.empty( ) || definition.empty( )) {
        return core_update(CoreStatus::INVALID);
    }
    const std::scoped_lock LOCK(state->mutex);
    const auto             POSITION = state->sources.find(id);
    if (POSITION == state->sources.end( )) {
        if (tombstone_revision.has_value( )) {
            return core_update(CoreStatus::STALE_REVISION);
        }
        if (state->source_revision_exhausted( )) {
            return core_update(CoreStatus::REVISION_EXHAUSTED);
        }
        auto position =
            state->sources
                .emplace(id,
                         State::Source{
                             .snapshot = {.definition = std::move(definition)},
                             .stream_ids = {}})
                .first;
        return core_update(CoreStatus::APPLIED,
                           state->advance_source_revision(position->second));
    }
    auto& source   = POSITION->second;
    auto& snapshot = source.snapshot;
    if (snapshot.removal_pending) {
        return core_update(CoreStatus::BUSY, snapshot.revision);
    }
    if (!snapshot.removed) {
        return core_update(snapshot.definition == definition
                               ? CoreStatus::UNCHANGED
                               : CoreStatus::CONFLICT,
                           snapshot.revision);
    }
    if (tombstone_revision != snapshot.revision) {
        return core_update(CoreStatus::STALE_REVISION, snapshot.revision);
    }
    if (state->source_revision_exhausted( )) {
        return core_update(CoreStatus::REVISION_EXHAUSTED, snapshot.revision);
    }
    snapshot.definition = std::move(definition);
    snapshot.removed    = false;
    return core_update(CoreStatus::APPLIED,
                       state->advance_source_revision(source));
}

std::optional<SourceSnapshot> InMemoryCore::read_source(
    const SourceId& id) const {
    const std::scoped_lock LOCK(state->mutex);
    const auto             POSITION = state->sources.find(id);
    if (POSITION == state->sources.end( )) {
        return std::nullopt;
    }
    return POSITION->second.snapshot;
}

std::optional<SourceDirectorySnapshot> InMemoryCore::read_source_directory(
    std::optional<std::uint64_t> after) const {
    const std::scoped_lock LOCK(state->mutex);
    const auto             CURSOR = after.value_or(0);
    if (CURSOR > state->directory_revision) {
        return std::nullopt;
    }
    SourceDirectorySnapshot snapshot{.cursor  = state->directory_revision,
                                     .entries = {}};
    for (const auto& [id, source] : state->sources) {
        if (source.directory_revision > CURSOR) {
            snapshot.entries.push_back({.id = id, .source = source.snapshot});
        }
    }
    return snapshot;
}

CoreUpdate InMemoryCore::update_source(const SourceId& id,
                                       std::uint64_t   expected_revision,
                                       std::string     definition) {
    if (definition.empty( )) {
        return core_update(CoreStatus::INVALID);
    }
    const std::scoped_lock LOCK(state->mutex);
    const auto             POSITION = state->sources.find(id);
    if (POSITION == state->sources.end( ) ||
        POSITION->second.snapshot.removed) {
        return core_update(CoreStatus::UNAVAILABLE);
    }
    auto& source   = POSITION->second;
    auto& snapshot = source.snapshot;
    if (snapshot.revision != expected_revision) {
        return core_update(CoreStatus::STALE_REVISION, snapshot.revision);
    }
    if (snapshot.removal_pending) {
        return core_update(CoreStatus::BUSY, snapshot.revision);
    }
    if (snapshot.definition == definition) {
        return core_update(CoreStatus::UNCHANGED, snapshot.revision);
    }
    if (has_outstanding_attempt(snapshot)) {
        return core_update(CoreStatus::BUSY, snapshot.revision);
    }
    if (state->source_revision_exhausted( )) {
        return core_update(CoreStatus::REVISION_EXHAUSTED, snapshot.revision);
    }
    snapshot.definition = std::move(definition);
    return core_update(CoreStatus::APPLIED,
                       state->advance_source_revision(source));
}

CoreUpdate InMemoryCore::remove_source(const SourceId& id,
                                       std::uint64_t   expected_revision) {
    const std::scoped_lock LOCK(state->mutex);
    const auto             POSITION = state->sources.find(id);
    if (POSITION == state->sources.end( )) {
        return core_update(CoreStatus::UNAVAILABLE);
    }
    auto& source   = POSITION->second;
    auto& snapshot = source.snapshot;
    if (snapshot.revision != expected_revision) {
        return core_update(CoreStatus::STALE_REVISION, snapshot.revision);
    }
    if (snapshot.removed || snapshot.removal_pending) {
        return core_update(CoreStatus::UNCHANGED, snapshot.revision);
    }
    if (state->source_revision_exhausted( )) {
        return core_update(CoreStatus::REVISION_EXHAUSTED, snapshot.revision);
    }
    if (has_outstanding_attempt(snapshot)) {
        snapshot.retiring        = true;
        snapshot.removal_pending = true;
    } else {
        source.tombstone( );
    }
    return core_update(CoreStatus::APPLIED,
                       state->advance_source_revision(source));
}

CoreUpdate InMemoryCore::place_source(const SourceId&         id,
                                      std::uint64_t           expected_revision,
                                      std::span<const NodeId> eligible_nodes) {
    const std::scoped_lock LOCK(state->mutex);
    const auto             POSITION = state->sources.find(id);
    if (POSITION == state->sources.end( ) ||
        POSITION->second.snapshot.removed) {
        return core_update(CoreStatus::UNAVAILABLE);
    }
    auto& source   = POSITION->second;
    auto& snapshot = source.snapshot;
    if (snapshot.revision != expected_revision) {
        return core_update(CoreStatus::STALE_REVISION, snapshot.revision);
    }
    if (snapshot.removal_pending) {
        return core_update(CoreStatus::BUSY, snapshot.revision);
    }

    std::vector<CountPlacementCandidate> candidates;
    for (const auto& node : eligible_nodes) {
        const auto MEMBER = state->members.find(node);
        if (MEMBER == state->members.end( ) || MEMBER->second.draining) {
            continue;
        }
        const bool IS_OWNER = snapshot.assignment.has_value( ) &&
                              snapshot.assignment->owner_id == node &&
                              snapshot.assignment->owner_incarnation ==
                                  MEMBER->second.registration.incarnation;
        candidates.push_back(
            {.node_id = node,
             .count   = state->source_count(MEMBER->second.registration) -
                      static_cast<std::size_t>(IS_OWNER),
             .has_local_feed = IS_OWNER});
    }
    const auto SELECTED = choose_least_loaded_node(candidates);
    if (!SELECTED.has_value( )) {
        return core_update(CoreStatus::UNAVAILABLE, snapshot.revision);
    }
    const auto& registration = state->members.at(*SELECTED).registration;
    return state->assign_source(id, source, *SELECTED,
                                registration.incarnation);
}

CoreUpdate InMemoryCore::State::assign_source(
    const SourceId& id, Source& source, const NodeId& owner,
    const NodeIncarnation& incarnation) {
    auto& snapshot = source.snapshot;
    if (snapshot.assignment.has_value( ) &&
        snapshot.assignment->owner_id == owner &&
        snapshot.assignment->owner_incarnation == incarnation &&
        !snapshot.retiring) {
        return core_update(CoreStatus::UNCHANGED, snapshot.revision);
    }
    if (has_outstanding_attempt(snapshot)) {
        return core_update(CoreStatus::BUSY, snapshot.revision);
    }
    if (source_revision_exhausted( ) ||
        source.last_generation.value == State::MAX_REVISION) {
        return core_update(CoreStatus::REVISION_EXHAUSTED, snapshot.revision);
    }

    SourceAssignment next{
        .source_id         = id,
        .owner_id          = owner,
        .owner_incarnation = incarnation,
        .generation        = {.value = source.last_generation.value + 1},
    };
    source.last_generation = next.generation;
    snapshot.assignment    = std::move(next);
    snapshot.attempt.reset( );
    snapshot.observation.reset( );
    snapshot.retiring = false;
    source.attempt_stream.reset( );
    return core_update(CoreStatus::APPLIED, advance_source_revision(source));
}

AttemptAuthorization InMemoryCore::authorize_attempt(
    const SourceId& id, std::uint64_t expected_revision,
    UpstreamAttemptId attempt_id) {
    const std::scoped_lock LOCK(state->mutex);
    const auto             POSITION = state->sources.find(id);
    if (POSITION == state->sources.end( )) {
        return { };
    }
    auto& source   = POSITION->second;
    auto& snapshot = source.snapshot;
    if (!snapshot.assignment.has_value( ) || snapshot.removed) {
        return { };
    }
    if (attempt_id.value.empty( )) {
        return {.update = core_update(CoreStatus::INVALID, snapshot.revision)};
    }
    if (!snapshot.retiring && snapshot.attempt.has_value( ) &&
        !is_inactive(snapshot) && snapshot.attempt->attempt_id == attempt_id) {
        return {.update = core_update(CoreStatus::UNCHANGED, snapshot.revision),
                .attempt = snapshot.attempt};
    }
    if (snapshot.revision != expected_revision) {
        return {.update =
                    core_update(CoreStatus::STALE_REVISION, snapshot.revision)};
    }
    if (snapshot.retiring || has_outstanding_attempt(snapshot)) {
        return {.update = core_update(CoreStatus::BUSY, snapshot.revision)};
    }
    if (state->source_revision_exhausted( )) {
        return {.update = core_update(CoreStatus::REVISION_EXHAUSTED,
                                      snapshot.revision)};
    }

    UpstreamAttempt attempt{.assignment = *snapshot.assignment,
                            .attempt_id = std::move(attempt_id)};
    if (!state->attempt_ids.insert(attempt.attempt_id.value).second) {
        return {.update = core_update(CoreStatus::CONFLICT, snapshot.revision)};
    }
    snapshot.attempt = std::move(attempt);
    snapshot.observation.reset( );
    source.attempt_stream.reset( );
    return {.update  = core_update(CoreStatus::APPLIED,
                                   state->advance_source_revision(source)),
            .attempt = snapshot.attempt};
}

std::optional<UpstreamObservation> InMemoryCore::dispatch_source_acquisition(
    SourceAcquisitionAdapter& adapter, const NodeId& node,
    const NodeIncarnation& incarnation, const UpstreamAttempt& attempt) const {
    return state->dispatch_source(adapter, node, incarnation, attempt,
                                  State::SourceOperation::ACQUIRE);
}

std::optional<UpstreamObservation> InMemoryCore::dispatch_source_retirement(
    SourceAcquisitionAdapter& adapter, const NodeId& node,
    const NodeIncarnation& incarnation, const UpstreamAttempt& attempt) const {
    return state->dispatch_source(adapter, node, incarnation, attempt,
                                  State::SourceOperation::RETIRE);
}

std::optional<UpstreamObservation> InMemoryCore::inspect_source_attempt(
    SourceAcquisitionAdapter& adapter, const NodeId& node,
    const NodeIncarnation& incarnation, const UpstreamAttempt& attempt) const {
    return state->dispatch_source(adapter, node, incarnation, attempt,
                                  State::SourceOperation::INSPECT);
}

/* qualify an adapter observation by the revision at which it was started. */
std::optional<UpstreamObservation> InMemoryCore::State::dispatch_source(
    SourceAcquisitionAdapter& adapter, const NodeId& node,
    const NodeIncarnation& incarnation, const UpstreamAttempt& attempt,
    SourceOperation operation) {
    const auto FINISH = [this](Source* source) {
        const std::scoped_lock LOCK(mutex);
        source->dispatching = false;
    };
    // the directory retains the record even after a concurrent removal.
    std::unique_ptr<Source, decltype(FINISH)> guard(nullptr, FINISH);
    std::uint64_t                             revision = 0;
    {
        const std::scoped_lock LOCK(mutex);
        const auto POSITION = sources.find(attempt.assignment.source_id);
        if (POSITION == sources.end( ) ||
            !exact_owner(attempt, node, incarnation)) {
            return std::nullopt;
        }
        auto&       source   = POSITION->second;
        const auto& snapshot = source.snapshot;
        if (source.dispatching || snapshot.attempt != attempt) {
            return std::nullopt;
        }
        revision = snapshot.revision;
        if (operation != SourceOperation::INSPECT) {
            const bool RETIRING = operation == SourceOperation::RETIRE;
            if (snapshot.retiring != RETIRING || is_inactive(snapshot) ||
                source_revision_exhausted( )) {
                return std::nullopt;
            }
            revision = advance_source_revision(source);
        }
        source.dispatching = true;
        guard.reset(&source);
    }
    SourceAdapterOperation callback =
        &SourceAcquisitionAdapter::inspect_attempt;
    switch (operation) {
        case SourceOperation::ACQUIRE:
            callback = &SourceAcquisitionAdapter::acquire;
            break;
        case SourceOperation::RETIRE:
            callback = &SourceAcquisitionAdapter::retire;
            break;
        case SourceOperation::INSPECT:
            break;
    }
    auto observation            = observe_upstream(adapter, callback, attempt);
    observation.source_revision = revision;
    return observation;
}

CoreUpdate InMemoryCore::begin_retirement(const UpstreamAttempt& attempt,
                                          std::uint64_t expected_revision) {
    const std::scoped_lock LOCK(state->mutex);
    const auto POSITION = state->sources.find(attempt.assignment.source_id);
    if (POSITION == state->sources.end( ) ||
        POSITION->second.snapshot.attempt != attempt) {
        return core_update(CoreStatus::UNAVAILABLE);
    }
    auto& source   = POSITION->second;
    auto& snapshot = source.snapshot;
    if (snapshot.revision != expected_revision) {
        return core_update(CoreStatus::STALE_REVISION, snapshot.revision);
    }
    if (source.dispatching) {
        return core_update(CoreStatus::BUSY, snapshot.revision);
    }
    if (snapshot.retiring || is_inactive(snapshot)) {
        return core_update(CoreStatus::UNCHANGED, snapshot.revision);
    }
    if (state->source_revision_exhausted( )) {
        return core_update(CoreStatus::REVISION_EXHAUSTED, snapshot.revision);
    }
    snapshot.retiring = true;
    return core_update(CoreStatus::APPLIED,
                       state->advance_source_revision(source));
}

CoreUpdate InMemoryCore::record_observation(
    const UpstreamObservation& observation) {
    if (!observation.source_revision.has_value( )) {
        return core_update(CoreStatus::INVALID);
    }
    return record_observation(observation, *observation.source_revision);
}

CoreUpdate InMemoryCore::record_observation(
    const UpstreamObservation& observation, std::uint64_t expected_revision) {
    const std::scoped_lock LOCK(state->mutex);
    const auto             POSITION =
        state->sources.find(observation.attempt.assignment.source_id);
    if (POSITION == state->sources.end( ) ||
        POSITION->second.snapshot.attempt != observation.attempt) {
        return core_update(CoreStatus::UNAVAILABLE);
    }
    auto& source   = POSITION->second;
    auto& snapshot = source.snapshot;
    if (snapshot.revision != expected_revision ||
        observation.source_revision.value_or(expected_revision) !=
            expected_revision) {
        return core_update(CoreStatus::STALE_REVISION, snapshot.revision);
    }
    if (observation.outcome.valueless_by_exception( )) {
        return core_update(CoreStatus::INVALID, snapshot.revision);
    }
    if (source.dispatching) {
        return core_update(CoreStatus::BUSY, snapshot.revision);
    }
    if (snapshot.observation.has_value( ) &&
        same_outcome(snapshot.observation->outcome, observation.outcome)) {
        return core_update(CoreStatus::UNCHANGED, snapshot.revision);
    }
    if (is_inactive(snapshot)) {
        return core_update(CoreStatus::CONFLICT, snapshot.revision);
    }
    if (state->source_revision_exhausted( )) {
        return core_update(CoreStatus::REVISION_EXHAUSTED, snapshot.revision);
    }
    const auto STATUS = State::apply_source_observation(source, observation);
    return core_update(STATUS, STATUS == CoreStatus::APPLIED
                                   ? state->advance_source_revision(source)
                                   : snapshot.revision);
}

CoreStatus InMemoryCore::State::apply_source_observation(
    Source& source, const UpstreamObservation& observation) {
    if (const auto* inactive =
            std::get_if<UpstreamInactive>(&observation.outcome);
        inactive != nullptr && inactive->evidence_reference.empty( )) {
        return CoreStatus::INVALID;
    }

    auto next = observation;
    if (const auto* ready = std::get_if<UpstreamReady>(&next.outcome)) {
        const auto STATUS = remember_ready(source, *ready);
        if (STATUS != CoreStatus::APPLIED) {
            return STATUS;
        }
    }
    if (source.snapshot.removal_pending &&
        std::holds_alternative<UpstreamInactive>(next.outcome)) {
        source.tombstone( );
    } else {
        source.snapshot.observation = std::move(next);
    }
    return CoreStatus::APPLIED;
}

/* keep the stream id fixed for its attempt and fresh across opens. */
CoreStatus InMemoryCore::State::remember_ready(Source&              source,
                                               const UpstreamReady& ready) {
    if (source.snapshot.retiring) {
        return CoreStatus::BUSY;
    }
    if (ready.stream_instance_id.value.empty( )) {
        return CoreStatus::INVALID;
    }
    if (source.attempt_stream == ready.stream_instance_id) {
        return CoreStatus::APPLIED;
    }
    auto stream = ready.stream_instance_id;
    if (source.attempt_stream.has_value( ) ||
        !source.stream_ids.insert(stream.value).second) {
        return CoreStatus::CONFLICT;
    }
    source.attempt_stream = std::move(stream);
    return CoreStatus::APPLIED;
}

}  // namespace patchbay
