/*
 * demonstrate temperature telemetry with an in-memory patchbay core. assign
 * a simulated sensor to one worker, bind two host jobs at another worker,
 * and read one sample for each shared relay delivery. close the dashboard
 * before the recorder to show how closing a binding changes relay demand.
 *
 * Author: Anupam Gupta <mapuna@gmail.com>
 * Copyright: Anupam Gupta <mapuna@gmail.com>
 */

#include <array>
#include <cstddef>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <optional>
#include <patchbay/core.hpp>
#include <stdexcept>
#include <string>
#include <variant>

namespace {

using namespace patchbay;

constexpr auto           CLUSTER_ID = "telemetry-demo";
const NodeId             FIELD{.value = "field"};
const NodeId             COLLECTOR{.value = "collector"};
const NodeIncarnation    FIELD_PROCESS{.value = "field-demo-process"};
const NodeIncarnation    COLLECTOR_PROCESS{.value = "collector-demo-process"};
const SubscriptionTarget TEMPERATURE{.source_id = {.value = "room-temperature"},
                                     .representation = {.value = "celsius"}};
constexpr int            INITIAL_TEMPERATURE_C = 21;

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

/* simulate one physical sensor open and retain its outcome on retry. */
class TemperatureSensor final : public SourceAcquisitionAdapter {
public:
    UpstreamObservation acquire(const UpstreamAttempt& attempt) override {
        if (!opened_attempt.has_value( )) {
            opened_attempt = attempt;
            active         = true;
        }
        return inspect_attempt(attempt);
    }

    UpstreamObservation retire(const UpstreamAttempt& attempt) override {
        if (opened_attempt == attempt) {
            active = false;
        }
        return inspect_attempt(attempt);
    }

    UpstreamObservation inspect_attempt(
        const UpstreamAttempt& attempt) override {
        if (opened_attempt != attempt) {
            return {.attempt = attempt, .outcome = UpstreamOutcomeUnknown{}};
        }
        if (active) {
            return {
                .attempt = attempt,
                .outcome = UpstreamReady{
                    .stream_instance_id = {.value = attempt.attempt_id.value}}};
        }
        return {.attempt = attempt,
                .outcome =
                    UpstreamInactive{.evidence_reference = "sensor stopped"}};
    }

    int read_celsius(const StreamInstance& stream) {
        require(opened_attempt.has_value( ) &&
                    inspect_attempt(*opened_attempt).ready_stream( ) == stream,
                "the requested sensor stream is unavailable");
        return next_temperature_c++;
    }

private:
    std::optional<UpstreamAttempt> opened_attempt;
    bool                           active             = false;
    int                            next_temperature_c = INITIAL_TEMPERATURE_C;
};

/* publish the field reader only after the adapter reports it ready. */
UpstreamAttempt start_sensor(InMemoryCore& core, TemperatureSensor& sensor) {
    const auto REGISTERED =
        core.register_source(TEMPERATURE.source_id, "simulated room sensor");
    require(REGISTERED.status == CoreStatus::APPLIED,
            "could not register sensor");
    const auto PLACED = core.place_source(
        TEMPERATURE.source_id, REGISTERED.revision, std::array{FIELD});
    require(PLACED.status == CoreStatus::APPLIED, "could not place sensor");
    const auto AUTHORIZED = core.authorize_attempt(
        TEMPERATURE.source_id, PLACED.revision, {.value = "sensor-open-1"});
    if (!AUTHORIZED.attempt.has_value( )) {
        throw std::runtime_error("could not authorize sensor open");
    }
    const auto OBSERVATION = core.dispatch_source_acquisition(
        sensor, FIELD, FIELD_PROCESS, *AUTHORIZED.attempt);
    require(
        OBSERVATION.has_value( ) && OBSERVATION->ready_stream( ).has_value( ) &&
            core.record_observation(*OBSERVATION).status == CoreStatus::APPLIED,
        "could not publish sensor stream");
    return *AUTHORIZED.attempt;
}

/* use a ticket at the collector and attach the fixed host-approved target. */
std::unique_ptr<ClientSessionBinding> start_job(
    InMemoryCore& core, ClientSessionAdmission& ingress,
    ClientSessionAdmission& collector, const std::string& job) {
    const SessionAdmissionRequest REQUEST{
        .request_id = "start-" + job,
        .connection = {.session_id = {.value = job},
                       .generation = {.value = 1}}};
    const auto        RESULT = ingress.reserve_session(REQUEST);
    const auto* const TICKET = std::get_if<SessionAdmissionTicket>(&RESULT);
    require(TICKET != nullptr && TICKET->serving_node_id == COLLECTOR &&
                TICKET->serving_incarnation == COLLECTOR_PROCESS,
            "could not book the collector for the job");
    auto binding = collector.prepare_connection(REQUEST.connection);
    if (binding == nullptr ||
        binding->bind_session(*TICKET) != SessionBindResult::BOUND) {
        static_cast<void>(ingress.cancel_session(*TICKET));
        throw std::runtime_error("could not bind the job at the collector");
    }
    require(
        core.set_subscriptions(*TICKET, 0, std::array{TEMPERATURE}).status ==
            CoreStatus::APPLIED,
        "could not subscribe the job to the sensor");
    return binding;
}

/* use one in-process transfer for the group that the collector needs. */
int read_shared_sample(const InMemoryCore& core, TemperatureSensor& sensor,
                       std::size_t expected_jobs) {
    const auto DEMAND = core.read_peer_demand(COLLECTOR, COLLECTOR_PROCESS);
    require(DEMAND.size( ) == 1, "expected one shared sensor relay");
    const auto& relay = DEMAND.front( );
    require(relay.subscribers == expected_jobs &&
                relay.representation == TEMPERATURE.representation &&
                core.peer_relay_allowed(COLLECTOR, COLLECTOR_PROCESS,
                                        relay.stream, relay.representation),
            "the relay does not match the current jobs");
    const int TEMPERATURE_C = sensor.read_celsius(relay.stream);
    std::cerr << "field -> collector: 1 sample read for " << relay.subscribers
              << " job(s)\n";
    return TEMPERATURE_C;
}

/* withdraw the route and report the sensor's confirmed stop. */
void stop_sensor(InMemoryCore& core, TemperatureSensor& sensor,
                 const UpstreamAttempt& attempt) {
    const auto SOURCE = core.read_source(TEMPERATURE.source_id);
    require(SOURCE.has_value( ) &&
                core.remove_source(TEMPERATURE.source_id, SOURCE->revision)
                        .status == CoreStatus::APPLIED,
            "could not remove the sensor");
    const auto OBSERVATION =
        core.dispatch_source_retirement(sensor, FIELD, FIELD_PROCESS, attempt);
    require(
        OBSERVATION.has_value( ) &&
            std::holds_alternative<UpstreamInactive>(OBSERVATION->outcome) &&
            core.record_observation(*OBSERVATION).status == CoreStatus::APPLIED,
        "could not confirm the sensor stopped");
}

}  // namespace

int main( ) {
    try {
        InMemoryCore core({.cluster_id = CLUSTER_ID});
        require(core.join_node({.cluster_id  = CLUSTER_ID,
                                .node_id     = FIELD,
                                .incarnation = FIELD_PROCESS}) ==
                    CoreStatus::APPLIED,
                "could not join the field worker");
        require(core.join_node({.cluster_id    = CLUSTER_ID,
                                .node_id       = COLLECTOR,
                                .incarnation   = COLLECTOR_PROCESS,
                                .session_limit = 2}) == CoreStatus::APPLIED,
                "could not join the collector worker");
        TemperatureSensor sensor;
        const auto        ATTEMPT = start_sensor(core, sensor);
        const auto        INGRESS = core.client_admission(FIELD, FIELD_PROCESS);
        const auto        COLLECTOR_ADMISSION =
            core.client_admission(COLLECTOR, COLLECTOR_PROCESS);
        require(INGRESS != nullptr && COLLECTOR_ADMISSION != nullptr,
                "could not open worker admission");
        const auto DASHBOARD =
            start_job(core, *INGRESS, *COLLECTOR_ADMISSION, "dashboard");
        const auto RECORDER =
            start_job(core, *INGRESS, *COLLECTOR_ADMISSION, "recorder");

        std::cout << "sample,temperature_c\n";
        const auto FIRST = read_shared_sample(core, sensor, 2);
        std::cerr << "dashboard: " << FIRST << " C\n";
        std::cout << "1," << FIRST << '\n';

        DASHBOARD->close_session( );
        std::cerr << "dashboard closed\n";
        const auto SECOND = read_shared_sample(core, sensor, 1);
        std::cout << "2," << SECOND << '\n';

        RECORDER->close_session( );
        require(core.read_peer_demand(COLLECTOR, COLLECTOR_PROCESS).empty( ),
                "relay demand remained after both jobs closed");
        std::cerr << "recorder closed: no relay demand\n";
        stop_sensor(core, sensor, ATTEMPT);
        require(static_cast<bool>(std::cout.flush( )),
                "could not write CSV output");
    } catch (const std::exception& error) {
        std::cerr << "telemetry: " << error.what( ) << '\n';
        return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}
