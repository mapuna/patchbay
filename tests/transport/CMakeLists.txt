#[[
build the transport and optional raft qualification probes. check whether
grpc's tls backend exposes the openssl initialization used by the probe
executables before they load credentials.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

cmake_minimum_required(VERSION 3.20)
project(patchbay_transport_tests LANGUAGES CXX)

option(PATCHBAY_BUILD_NURAFT_PROBE "Build the NuRaft qualification probe" OFF)
if(PATCHBAY_BUILD_NURAFT_PROBE)
    include(../../cmake/patchbay-core.cmake)
    patchbay_add_core(patchbay)
endif()
include(../../cmake/patchbay-grpc.cmake)
add_subdirectory(../../src/transport peer-transport)

add_executable(patchbay_transport_probe probe.cpp)
patchbay_add_grpc_schema(patchbay_transport_probe probe.proto)
target_link_libraries(patchbay_transport_probe PRIVATE patchbay_peer_transport)

add_executable(patchbay_admission_transport_probe admission_probe.cpp)
target_link_libraries(patchbay_admission_transport_probe PRIVATE patchbay_peer_transport)
target_include_directories(patchbay_admission_transport_probe PRIVATE ../../src)
set_target_properties(patchbay_admission_transport_probe PROPERTIES CXX_EXTENSIONS OFF)

add_executable(patchbay_peer_node_probe peer_node_probe.cpp)
target_link_libraries(patchbay_peer_node_probe PRIVATE patchbay_peer_transport)
set_target_properties(patchbay_peer_node_probe PROPERTIES CXX_EXTENSIONS OFF)

include(CheckCXXSourceCompiles)
set(CMAKE_REQUIRED_LIBRARIES "${patchbay_grpc_library}")
check_cxx_source_compiles([=[
    #include <openssl/ssl.h>

    int main() {
        return OPENSSL_init_ssl(OPENSSL_INIT_NO_ATEXIT, nullptr) == 1 ? 0 : 1;
    }
]=] PATCHBAY_PROBE_OPENSSL)
unset(CMAKE_REQUIRED_LIBRARIES)

if(PATCHBAY_PROBE_OPENSSL)
    target_compile_definitions(patchbay_transport_probe PRIVATE PATCHBAY_PROBE_OPENSSL)
    target_compile_definitions(patchbay_admission_transport_probe PRIVATE PATCHBAY_PROBE_OPENSSL)
    target_compile_definitions(patchbay_peer_node_probe PRIVATE PATCHBAY_PROBE_OPENSSL)
endif()

if(PATCHBAY_BUILD_NURAFT_PROBE)
    add_executable(patchbay_nuraft_probe nuraft_probe.cpp)
    target_link_libraries(patchbay_nuraft_probe PRIVATE patchbay_peer_raft)
    set_target_properties(patchbay_nuraft_probe PROPERTIES CXX_EXTENSIONS OFF)
    enable_testing()
    add_test(NAME patchbay_nuraft_probe COMMAND patchbay_nuraft_probe)
    set_tests_properties(patchbay_nuraft_probe PROPERTIES TIMEOUT 20)
    add_executable(patchbay_peer_raft_probe peer_raft_probe.cpp)
    target_link_libraries(patchbay_peer_raft_probe PRIVATE patchbay_peer_raft)
    set_target_properties(patchbay_peer_raft_probe PROPERTIES CXX_EXTENSIONS OFF)
    if(PATCHBAY_PROBE_OPENSSL)
        target_compile_definitions(patchbay_peer_raft_probe PRIVATE PATCHBAY_PROBE_OPENSSL)
    endif()
endif()
