# Build Dependencies

Patchbay requires CMake 3.20 or newer and a C++20 compiler and standard library. The default core build needs only the platform toolchain. [CMake downloads](https://cmake.org/download/)

The telemetry example models two workers in one process, so it uses the core build. The chat example sends data between separate processes, so it also needs the cluster component. CMake installs the headers, compiled libraries, and package metadata that the examples use in their separate builds. [Build and Examples](GUIDE.md#build-and-examples)

Patchbay 0.3.0 targets Linux. The Windows and macOS toolchain notes cover future release qualification.

| Platform | Tools to Install | Verification |
| --- | --- | --- |
| Linux | GCC with C++ support (`g++`), the matching C++ standard library headers, and Make. [GCC C++ support](https://gcc.gnu.org/projects/cxx-status.html) | Built and tested with GCC 13.3 and CMake 4.5.1 on Ubuntu. |
| Windows 11 and Windows Server | MSVC Build Tools with the **Desktop development with C++** workload, including a Windows SDK. [Microsoft installation guide](https://learn.microsoft.com/en-us/cpp/build/vscpp-step-0-installation?view=msvc-170) | Windows build and runtime checks are pending. |
| macOS | Xcode or the Command Line Tools for Xcode, using a version supported on your macOS release. Apple lists C++20 library support by Xcode version. [Command Line Tools](https://developer.apple.com/documentation/xcode/installing-the-command-line-tools/) · [Apple C++ support](https://developer.apple.com/xcode/cpp/) | macOS build and runtime checks are pending. |

## Core Library

Run from the repository root with the system C++ toolchain. On Windows, use Developer PowerShell for Visual Studio.

```sh
cmake -S . -B build
cmake --build build --config Release
cmake --install build --config Release --prefix build/install
```

## Transport Dependencies

The optional peer transport and standalone probes require gRPC C++ 1.84 or later, the Protobuf C++ library and `protoc`, and `grpc_cpp_plugin`. Install the code generators with their corresponding libraries. The Linux container tests also use the OpenSSL 3 command-line tool. Use a separate build directory for each dependency mode.

An admission request carries fields such as a session ID and a destination incarnation. The `.proto` file describes those fields. `protoc` generates the message classes, `grpc_cpp_plugin` generates the client and server interfaces, and the gRPC library carries their calls. The generated files live in the build directory. [Peer Transport](GUIDE.md#peer-transport)

To build the transport with the main project, configure from the repository root with `-S .` and `-DPATCHBAY_BUILD_TRANSPORT=ON`. For a manifest build of the main project, also set `VCPKG_MANIFEST_DIR` to the absolute path to `tests/transport`.

### OS Packages

Install compatible development libraries and tools through the OS package manager or provide an SDK prefix. CMake searches the usual system locations. Set `CMAKE_PREFIX_PATH` if the packages are installed in a different prefix. Some distributions split the compilers and plugins into separate packages. If gRPC supplies pkg-config metadata, CMake can also use it to locate the library. Put the matching `protoc` and `grpc_cpp_plugin` on `PATH` when the package does not export those tools to CMake.

```sh
cmake -S tests/transport -B build/probe-native
cmake --build build/probe-native --config Release
```

### Project vcpkg Manifest

Set `VCPKG_ROOT` to the vcpkg checkout you want to use. CMake installs the versions selected by `tests/transport/vcpkg.json` under `build/probe-manifest/vcpkg_installed`. The first configure can compile dependencies missing from the binary cache. Use `$env:VCPKG_ROOT` in PowerShell. [vcpkg CMake toolchain documentation](https://learn.microsoft.com/en-us/vcpkg/users/buildsystems/cmake-integration)

```sh
cmake -S tests/transport -B build/probe-manifest -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" -DVCPKG_MANIFEST_MODE=ON
cmake --build build/probe-manifest --config Release
```

### Centralized vcpkg

Use classic mode to build with packages already installed in the selected vcpkg checkout. The transport uses `grpc[codegen]` and Protobuf. Install `openssl[tools]` there if you also want to use that checkout's OpenSSL executable for the container tests.

```sh
cmake -S tests/transport -B build/probe-classic -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" -DVCPKG_MANIFEST_MODE=OFF
cmake --build build/probe-classic --config Release
```

### Peer Session Authority

The optional networked runtime uses NuRaft and SQLite. Its Linux qualification used NuRaft 3.0.0 and SQLite 3.54.1 from the centralized vcpkg checkout. Install those packages alongside the transport dependencies in the same checkout or supply a compatible SDK prefix. This option uses preinstalled dependencies. The standalone manifest covers the transport probes that use gRPC alone.

```sh
cmake -S . -B build/peer-raft -DPATCHBAY_BUILD_PEER_RAFT=ON -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" -DVCPKG_MANIFEST_MODE=OFF
cmake --build build/peer-raft --config Release
```

To run the in-process election and durability probe, configure `tests/transport` with `-DPATCHBAY_BUILD_NURAFT_PROBE=ON`, build it, and run CTest. The Compose runner accepts `--nuraft` with classic dependencies or a compatible SDK prefix. [NuRaft](https://github.com/eBay/NuRaft) · [SQLite](https://sqlite.org/)
