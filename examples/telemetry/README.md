# Sensor Telemetry

The `field` worker owns one simulated room temperature sensor. The `collector` worker runs a terminal dashboard and a CSV recorder. Each job binds its own capacity ticket and subscribes to the Celsius readings. Patchbay groups both subscriptions as one remote relay demand because they share a worker, a stream, and a representation. The example uses the in-memory core to coordinate two logical workers in one process. The host reads and shares the sample in that process.

The dashboard and recorder are both sessions because the host places and closes them independently. Each consumes one slot on `collector`. When the dashboard closes, the recorder's slot and subscription keep the shared relay demand alive. [Placement and Admission](../../GUIDE.md#placement-and-admission) · [Subscriptions and Relays](../../GUIDE.md#subscriptions-and-relays)

## Build and Run

Run from the repository root on Linux with CMake and a C++20 compiler. Use the listed install prefix or set `CMAKE_PREFIX_PATH` to an existing Patchbay 0.3.0 installation.

```sh
cmake -S . -B build/core -DCMAKE_BUILD_TYPE=Release
cmake --build build/core
cmake --install build/core --prefix build/core/install

cmake -S examples/telemetry -B build/telemetry -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH="$PWD/build/core/install"
cmake --build build/telemetry
./build/telemetry/telemetry > readings.csv
```

The terminal displays the dashboard and the number of jobs sharing each read. Both jobs get the first reading. The recorder continues after the dashboard closes. When the recorder closes, relay demand drops to zero and the host explicitly stops the sensor.

```text
field -> collector: 1 sample read for 2 job(s)
dashboard: 21 C
dashboard closed
field -> collector: 1 sample read for 1 job(s)
recorder closed: no relay demand
```

The redirected `readings.csv` contains both readings.

```csv
sample,temperature_c
1,21
2,22
```

## Source Files

| File | Role |
| --- | --- |
| [telemetry.cpp](telemetry.cpp) | Implements the simulated sensor adapter, admission for the two jobs, and delivery to the dashboard and CSV writer. |
| [CMakeLists.txt](CMakeLists.txt) | Builds the standalone program against the installed `patchbay::patchbay` target. |
