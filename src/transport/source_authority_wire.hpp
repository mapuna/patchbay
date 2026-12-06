/*
 * translate source owners, attempts, observations, and directory records
 * between the library and the authority log. preserve the owner incarnation,
 * generation, and dispatch revision so a delayed observation cannot be
 * substituted for the result of a later operation.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_SOURCE_AUTHORITY_WIRE_HPP
#define PATCHBAY_TRANSPORT_SOURCE_AUTHORITY_WIRE_HPP

#include <optional>
#include <patchbay/core.hpp>
#include <utility>
#include <variant>

#include "peer_control.pb.h"

namespace patchbay::transport {

[[nodiscard]] inline v1::SourceOwnerRecord encode_assignment(
    const SourceAssignment& assignment) {
    v1::SourceOwnerRecord wire;
    wire.set_source_id(assignment.source_id.value);
    wire.mutable_owner( )->set_node_id(assignment.owner_id.value);
    wire.mutable_owner( )->set_incarnation(assignment.owner_incarnation.value);
    wire.set_generation(assignment.generation.value);
    return wire;
}

[[nodiscard]] inline std::optional<SourceAssignment> decode_assignment(
    const v1::SourceOwnerRecord& wire) {
    if (wire.source_id( ).empty( ) || wire.owner( ).node_id( ).empty( ) ||
        wire.owner( ).incarnation( ).empty( ) || !wire.has_generation( )) {
        return std::nullopt;
    }
    return SourceAssignment{
        .source_id         = {.value = wire.source_id( )},
        .owner_id          = {.value = wire.owner( ).node_id( )},
        .owner_incarnation = {.value = wire.owner( ).incarnation( )},
        .generation        = {.value = wire.generation( )},
    };
}

[[nodiscard]] inline v1::SourceAttemptRecord encode_attempt(
    const UpstreamAttempt& attempt) {
    v1::SourceAttemptRecord wire;
    *wire.mutable_assignment( ) = encode_assignment(attempt.assignment);
    wire.set_attempt_id(attempt.attempt_id.value);
    return wire;
}

[[nodiscard]] inline std::optional<UpstreamAttempt> decode_attempt(
    const v1::SourceAttemptRecord& wire) {
    auto assignment = decode_assignment(wire.assignment( ));
    if (!assignment || wire.attempt_id( ).empty( )) {
        return std::nullopt;
    }
    return UpstreamAttempt{.assignment = std::move(*assignment),
                           .attempt_id = {.value = wire.attempt_id( )}};
}

[[nodiscard]] inline v1::SourceObservationRecord encode_observation(
    const UpstreamObservation& observation) {
    v1::SourceObservationRecord wire;
    *wire.mutable_attempt( ) = encode_attempt(observation.attempt);
    if (observation.source_revision) {
        wire.set_revision(*observation.source_revision);
    }
    if (const auto* ready = std::get_if<UpstreamReady>(&observation.outcome)) {
        wire.set_ready_stream(ready->stream_instance_id.value);
    } else if (const auto* inactive =
                   std::get_if<UpstreamInactive>(&observation.outcome)) {
        wire.set_inactivity_evidence(inactive->evidence_reference);
    } else if (std::holds_alternative<UpstreamInProgress>(
                   observation.outcome)) {
        wire.set_in_progress(true);
    } else if (std::holds_alternative<UpstreamOutcomeUnknown>(
                   observation.outcome)) {
        wire.set_unknown(true);
    }
    return wire;
}

[[nodiscard]] inline std::optional<UpstreamOutcome> decode_source_outcome(
    const v1::SourceObservationRecord& wire) {
    switch (wire.outcome_case( )) {
        case v1::SourceObservationRecord::kUnknown:
            return UpstreamOutcomeUnknown{ };
        case v1::SourceObservationRecord::kInProgress:
            return UpstreamInProgress{ };
        case v1::SourceObservationRecord::kReadyStream:
            return UpstreamReady{
                .stream_instance_id = {.value = wire.ready_stream( )}};
        case v1::SourceObservationRecord::kInactivityEvidence:
            return UpstreamInactive{.evidence_reference =
                                        wire.inactivity_evidence( )};
        case v1::SourceObservationRecord::OUTCOME_NOT_SET:
            return std::nullopt;
    }
    return std::nullopt;
}

[[nodiscard]] inline std::optional<UpstreamObservation> decode_observation(
    const v1::SourceObservationRecord& wire) {
    auto attempt = decode_attempt(wire.attempt( ));
    auto outcome = decode_source_outcome(wire);
    if (!attempt || !outcome) {
        return std::nullopt;
    }
    return UpstreamObservation{
        .attempt         = std::move(*attempt),
        .outcome         = std::move(*outcome),
        .source_revision = wire.has_revision( )
                               ? std::optional{wire.revision( )}
                               : std::nullopt,
    };
}

[[nodiscard]] inline v1::SourceDirectoryRecord encode_source_record(
    const SourceId& id, const SourceSnapshot& source) {
    v1::SourceDirectoryRecord wire;
    wire.set_id(id.value);
    wire.set_revision(source.revision);
    wire.set_definition(source.definition);
    if (source.assignment) {
        *wire.mutable_assignment( ) = encode_assignment(*source.assignment);
    }
    if (source.attempt) {
        *wire.mutable_attempt( ) = encode_attempt(*source.attempt);
    }
    if (source.observation) {
        *wire.mutable_observation( ) = encode_observation(*source.observation);
    }
    wire.set_retiring(source.retiring);
    wire.set_removed(source.removed);
    wire.set_removal_pending(source.removal_pending);
    return wire;
}

[[nodiscard]] inline std::optional<SourceDirectoryEntry> decode_source_record(
    const v1::SourceDirectoryRecord& wire) {
    SourceSnapshot source{
        .revision        = wire.revision( ),
        .definition      = wire.definition( ),
        .assignment      = decode_assignment(wire.assignment( )),
        .attempt         = decode_attempt(wire.attempt( )),
        .observation     = decode_observation(wire.observation( )),
        .retiring        = wire.retiring( ),
        .removed         = wire.removed( ),
        .removal_pending = wire.removal_pending( ),
    };
    if (wire.id( ).empty( ) || (wire.has_assignment( ) && !source.assignment) ||
        (wire.has_attempt( ) && !source.attempt) ||
        (wire.has_observation( ) && !source.observation) ||
        (source.assignment &&
         source.assignment->source_id.value != wire.id( )) ||
        (source.attempt && (!source.assignment || source.attempt->assignment !=
                                                      *source.assignment)) ||
        (source.observation &&
         (!source.attempt || source.observation->attempt != *source.attempt))) {
        return std::nullopt;
    }
    return SourceDirectoryEntry{.id     = {.value = wire.id( )},
                                .source = std::move(source)};
}

}  // namespace patchbay::transport

#endif
