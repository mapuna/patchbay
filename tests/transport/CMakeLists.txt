#[[
build the tls qualification probe and exercise the production peer control
transport with two processes in the admission probe.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

cmake_minimum_required(VERSION 3.20)
project(patchbay_transport_tests LANGUAGES CXX)

include(../../cmake/patchbay-grpc.cmake)
add_subdirectory(../../src/transport peer-transport)

add_executable(patchbay_transport_probe probe.cpp)
patchbay_add_grpc_schema(patchbay_transport_probe probe.proto)
target_link_libraries(patchbay_transport_probe PRIVATE patchbay_peer_transport)

add_executable(patchbay_admission_transport_probe admission_probe.cpp)
target_link_libraries(patchbay_admission_transport_probe PRIVATE patchbay_peer_transport)
target_include_directories(patchbay_admission_transport_probe PRIVATE ../../src)
set_target_properties(patchbay_admission_transport_probe PROPERTIES CXX_EXTENSIONS OFF)
