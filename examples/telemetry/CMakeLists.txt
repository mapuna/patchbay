#[[
build the telemetry example against the installed patchbay core. keep the
example separate from the library build so it only uses public interfaces.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

cmake_minimum_required(VERSION 3.20)
project(patchbay_telemetry LANGUAGES CXX)

find_package(patchbay 0.4.0 EXACT CONFIG REQUIRED)

add_executable(telemetry telemetry.cpp)
target_link_libraries(telemetry PRIVATE patchbay::patchbay)
set_target_properties(telemetry PROPERTIES CXX_EXTENSIONS OFF)
