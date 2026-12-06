/*
 * apply committed worker joins, drains, and departures. distinguish stable
 * node ids from process incarnations, retain retired incarnations, and
 * deliver changes in log order so a worker can refresh its local roster.
 * retain the host's evidence when it retires a failed process. voter
 * membership is maintained separately from this directory.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#ifndef PATCHBAY_TRANSPORT_WORKER_DIRECTORY_HPP
#define PATCHBAY_TRANSPORT_WORKER_DIRECTORY_HPP

#include <cstdint>
#include <limits>
#include <map>
#include <patchbay/core.hpp>
#include <set>
#include <string>
#include <vector>

#include "peer_control.pb.h"

namespace patchbay::transport {

class WorkerDirectory {
public:
    [[nodiscard]] const std::vector<v1::WorkerRecord>& history( ) const {
        return changes;
    }

    [[nodiscard]] bool restore(
        const google::protobuf::RepeatedPtrField<v1::WorkerRecord>& records) {
        for (const auto& record : records) {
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
            if (record.revision( ) != changes.size( ) + 1 ||
                apply(command).status( ) !=
                    static_cast<std::uint32_t>(CoreStatus::APPLIED)) {
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] v1::WorkerCommandResult apply(
        const v1::WorkerCommand& command) {
        if (command.has_read_after( )) {
            return read(command.read_after( ));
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

    std::map<std::string, Worker> workers;
    std::vector<v1::WorkerRecord> changes;
};

}  // namespace patchbay::transport

#endif
