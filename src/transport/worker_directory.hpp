/*
 * apply worker enrollments and process lifecycle changes in commit order.
 * keep each enrolled certificate name with its stable node id and check the
 * last enrollment revision before changing its address. track worker
 * incarnations and retirement evidence independently. replay the same records
 * when restoring a snapshot and serve them in order to workers refreshing
 * their rosters. voter membership is maintained separately.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_WORKER_DIRECTORY_HPP
#define PATCHBAY_TRANSPORT_WORKER_DIRECTORY_HPP

#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <patchbay/core.hpp>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "peer_control.pb.h"
#include "peer_membership.hpp"

namespace patchbay::transport {

class WorkerDirectory {
public:
    [[nodiscard]] const std::vector<v1::WorkerRecord>& history( ) const {
        return changes;
    }

    [[nodiscard]] bool restore(
        const google::protobuf::RepeatedPtrField<v1::WorkerRecord>& records) {
        WorkerDirectory restored;
        for (const auto& record : records) {
            if (record.revision( ) != restored.changes.size( ) + 1 ||
                !restored.replay(record)) {
                return false;
            }
        }
        *this = std::move(restored);
        return true;
    }

    [[nodiscard]] v1::WorkerCommandResult apply(
        const v1::WorkerCommand& command) {
        if (command.has_read_after( )) {
            return read(command.read_after( ));
        }
        if (command.has_enroll( )) {
            const auto& enrollment = command.enroll( );
            if (command.has_process( ) ||
                !enrollment.has_expected_revision( )) {
                return result(CoreStatus::INVALID);
            }
            auto response = result(enroll(enrollment.endpoint( ),
                                          enrollment.expected_revision( )));
            response.set_endpoint_revision(
                enrollment_revision(enrollment.endpoint( ).node_id( )));
            return response;
        }
        const auto& process = command.process( );
        if (process.node_id( ).empty( ) || process.incarnation( ).empty( )) {
            return result(CoreStatus::INVALID);
        }
        const auto FOUND = workers.find(process.node_id( ));
        if (command.has_join( )) {
            return join(process,
                        FOUND == workers.end( ) ? nullptr : &FOUND->second);
        }
        if (command.has_retire_failed_evidence( )) {
            return retire_failed(
                command, FOUND == workers.end( ) ? nullptr : &FOUND->second);
        }
        if (FOUND == workers.end( ) ||
            FOUND->second.current.process( ).incarnation( ) !=
                process.incarnation( )) {
            return result(CoreStatus::UNAVAILABLE);
        }
        return change(FOUND->second, command.action_case( ));
    }

private:
    struct Worker {
        v1::WorkerRecord      current;
        std::set<std::string> retired;
    };

    [[nodiscard]] bool replay(const v1::WorkerRecord& record) {
        if (record.has_endpoint( )) {
            const auto& endpoint = record.endpoint( );
            return !record.has_process( ) && !record.has_failure_evidence( ) &&
                   record.status( ) == v1::WORKER_STATUS_UNSPECIFIED &&
                   enroll(endpoint, enrollment_revision(endpoint.node_id( ))) ==
                       CoreStatus::APPLIED;
        }
        v1::WorkerCommand command;
        *command.mutable_process( ) = record.process( );
        switch (record.status( )) {
            case v1::WORKER_STATUS_ACTIVE:
                command.set_join(true);
                break;
            case v1::WORKER_STATUS_DRAINING:
                command.set_drain(true);
                break;
            case v1::WORKER_STATUS_LEFT:
                if (record.has_failure_evidence( )) {
                    command.set_retire_failed_evidence(
                        record.failure_evidence( ));
                } else {
                    command.set_leave(true);
                }
                break;
            default:
                return false;
        }
        return apply(command).status( ) ==
               static_cast<std::uint32_t>(CoreStatus::APPLIED);
    }

    [[nodiscard]] std::uint64_t enrollment_revision(
        const std::string& node) const {
        const auto FOUND = enrollment_revisions.find(node);
        return FOUND == enrollment_revisions.end( ) ? 0 : FOUND->second;
    }

    [[nodiscard]] CoreStatus enroll(const v1::WorkerEndpoint& endpoint,
                                    std::uint64_t expected_revision) {
        constexpr std::size_t MAX_ENDPOINT_BYTES = 1024;
        if (!valid_peer_endpoint(endpoint.node_id( ), endpoint.address( ),
                                 endpoint.certificate_dns( )) ||
            endpoint.ByteSizeLong( ) > MAX_ENDPOINT_BYTES) {
            return CoreStatus::INVALID;
        }
        const auto CERTIFICATE =
            peer_certificate_key(endpoint.certificate_dns( ));
        const auto REVISION = enrollment_revision(endpoint.node_id( ));
        if (expected_revision != REVISION) {
            return CoreStatus::STALE_REVISION;
        }
        if (REVISION > 0) {
            const auto& current = changes[REVISION - 1].endpoint( );
            if (current.certificate_dns( ) != endpoint.certificate_dns( )) {
                return CoreStatus::CONFLICT;
            }
            if (current.address( ) == endpoint.address( )) {
                return CoreStatus::UNCHANGED;
            }
        } else if (certificate_names.contains(CERTIFICATE)) {
            return CoreStatus::CONFLICT;
        }
        if (changes.size( ) == (std::numeric_limits<std::uint64_t>::max)( )) {
            return CoreStatus::REVISION_EXHAUSTED;
        }
        v1::WorkerRecord next;
        *next.mutable_endpoint( ) = endpoint;
        next.set_revision(changes.size( ) + 1);
        changes.push_back(std::move(next));
        enrollment_revisions.insert_or_assign(endpoint.node_id( ),
                                              changes.size( ));
        if (REVISION == 0) {
            certificate_names.insert(CERTIFICATE);
        }
        return CoreStatus::APPLIED;
    }

    [[nodiscard]] v1::WorkerCommandResult retire_failed(
        const v1::WorkerCommand& command, Worker* worker) {
        const auto& evidence = command.retire_failed_evidence( );
        const auto& process  = command.process( );
        if (evidence.empty( )) {
            return result(CoreStatus::INVALID);
        }
        if (worker == nullptr) {
            return result(CoreStatus::UNAVAILABLE);
        }
        if (worker->retired.contains(process.incarnation( ))) {
            return result(CoreStatus::UNCHANGED);
        }
        if (worker->current.process( ).incarnation( ) !=
            process.incarnation( )) {
            return result(CoreStatus::CONFLICT);
        }
        return apply_change(*worker, process, v1::WORKER_STATUS_LEFT, evidence);
    }

    [[nodiscard]] v1::WorkerCommandResult result(CoreStatus status) const {
        v1::WorkerCommandResult response;
        response.set_status(static_cast<std::uint32_t>(status));
        response.set_cursor(changes.size( ));
        return response;
    }

    [[nodiscard]] v1::WorkerCommandResult read(std::uint64_t after) const {
        if (after > changes.size( )) {
            return result(CoreStatus::STALE_REVISION);
        }
        auto                  response  = result(CoreStatus::UNCHANGED);
        constexpr std::size_t PAGE_SIZE = 128;
        for (auto index = static_cast<std::size_t>(after);
             index < changes.size( ) &&
             response.changes_size( ) < static_cast<int>(PAGE_SIZE);
             ++index) {
            *response.add_changes( ) = changes[index];
            response.set_cursor(index + 1);
        }
        return response;
    }

    [[nodiscard]] v1::WorkerCommandResult join(const v1::NodeProcess& process,
                                               const Worker*          worker) {
        if (worker != nullptr) {
            if (worker->current.process( ).incarnation( ) ==
                process.incarnation( )) {
                const auto STATUS =
                    worker->current.status( ) == v1::WORKER_STATUS_LEFT
                        ? CoreStatus::CONFLICT
                        : CoreStatus::UNCHANGED;
                return result(STATUS);
            }
            if (worker->current.status( ) != v1::WORKER_STATUS_LEFT ||
                worker->retired.contains(process.incarnation( ))) {
                return result(CoreStatus::CONFLICT);
            }
        }
        auto& target = workers.try_emplace(process.node_id( )).first->second;
        return apply_change(target, process, v1::WORKER_STATUS_ACTIVE);
    }

    [[nodiscard]] v1::WorkerCommandResult change(
        Worker& worker, v1::WorkerCommand::ActionCase action) {
        switch (action) {
            case v1::WorkerCommand::kDrain:
                if (worker.current.status( ) == v1::WORKER_STATUS_ACTIVE) {
                    return apply_change(worker, worker.current.process( ),
                                        v1::WORKER_STATUS_DRAINING);
                }
                return result(worker.current.status( ) ==
                                      v1::WORKER_STATUS_DRAINING
                                  ? CoreStatus::UNCHANGED
                                  : CoreStatus::CONFLICT);
            case v1::WorkerCommand::kLeave:
                if (worker.current.status( ) == v1::WORKER_STATUS_DRAINING) {
                    return apply_change(worker, worker.current.process( ),
                                        v1::WORKER_STATUS_LEFT);
                }
                return result(worker.current.status( ) == v1::WORKER_STATUS_LEFT
                                  ? CoreStatus::UNCHANGED
                                  : CoreStatus::BUSY);
            default:
                return result(CoreStatus::INVALID);
        }
    }

    [[nodiscard]] v1::WorkerCommandResult apply_change(
        Worker& worker, const v1::NodeProcess& process, v1::WorkerStatus status,
        const std::string& evidence = { }) {
        if (changes.size( ) == (std::numeric_limits<std::uint64_t>::max)( )) {
            return result(CoreStatus::REVISION_EXHAUSTED);
        }
        v1::WorkerRecord next;
        *next.mutable_process( ) = process;
        next.set_revision(changes.size( ) + 1);
        next.set_status(status);
        if (!evidence.empty( )) {
            next.set_failure_evidence(evidence);
        }
        changes.push_back(next);
        if (status == v1::WORKER_STATUS_LEFT) {
            worker.retired.insert(process.incarnation( ));
        }
        worker.current = std::move(next);
        return result(CoreStatus::APPLIED);
    }

    std::map<std::string, Worker>        workers;
    std::map<std::string, std::uint64_t> enrollment_revisions;
    std::set<std::string>                certificate_names;
    std::vector<v1::WorkerRecord>        changes;
};

}  // namespace patchbay::transport

#endif
