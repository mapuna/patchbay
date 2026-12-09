#[[
build the c++20 in-memory core as a static library and install its public
headers and cmake package for use by host applications. opt in to peer
transport, anonymity scheduling, and regression tests independently.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

cmake_minimum_required(VERSION 3.20)
project(patchbay VERSION 0.4.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
include(cmake/patchbay-core.cmake)
patchbay_add_core(patchbay)
add_library(patchbay::patchbay ALIAS patchbay)

target_include_directories(patchbay PUBLIC
    "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>"
)

install(DIRECTORY include/patchbay
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
    FILES_MATCHING PATTERN "*.hpp"
    PATTERN "anonymity" EXCLUDE
)
install(TARGETS patchbay EXPORT patchbay_targets
    ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}"
)
install(EXPORT patchbay_targets
    FILE patchbay-targets.cmake
    NAMESPACE patchbay::
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/patchbay"
)
write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/patchbay-config-version.cmake"
    COMPATIBILITY ExactVersion
)
install(FILES cmake/patchbay-config.cmake
    "${CMAKE_CURRENT_BINARY_DIR}/patchbay-config-version.cmake"
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/patchbay"
)

option(PATCHBAY_BUILD_TESTS "Build Patchbay regression tests" OFF)
option(PATCHBAY_BUILD_TRANSPORT "Build the private gRPC peer control transport" OFF)
option(PATCHBAY_BUILD_PEER_RAFT "Build the optional peer session authority" OFF)
option(PATCHBAY_BUILD_ANONYMITY "Build the optional anonymity extension" OFF)
if(PATCHBAY_BUILD_TRANSPORT OR PATCHBAY_BUILD_PEER_RAFT)
    include(cmake/patchbay-grpc.cmake)
    add_subdirectory(src/transport)
endif()

if(PATCHBAY_BUILD_ANONYMITY)
    find_package(OpenSSL 3.5 REQUIRED COMPONENTS Crypto)
    add_subdirectory(src/anonymity)
endif()

if(PATCHBAY_BUILD_TESTS)
    enable_testing()
    add_executable(patchbay_admission_tests tests/admission.cpp)
    target_link_libraries(patchbay_admission_tests PRIVATE patchbay::patchbay)
    add_test(NAME patchbay_admission COMMAND patchbay_admission_tests)
    set_tests_properties(patchbay_admission PROPERTIES TIMEOUT 30)
    if(PATCHBAY_BUILD_ANONYMITY)
        add_executable(patchbay_anonymity_tests tests/anonymity.cpp)
        target_include_directories(patchbay_anonymity_tests PRIVATE src/anonymity)
        target_link_libraries(patchbay_anonymity_tests PRIVATE patchbay::anonymity OpenSSL::Crypto)
        add_test(NAME patchbay_anonymity COMMAND patchbay_anonymity_tests)
        set_tests_properties(patchbay_anonymity PROPERTIES TIMEOUT 30)
    endif()
endif()
