#[[
build the c++20 in-memory core as a static library and install its public
headers and cmake package for use by host applications. opt in to the
private peer transport and admission regression tests independently.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

cmake_minimum_required(VERSION 3.20)
project(patchbay LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

include(GNUInstallDirs)
find_package(Threads REQUIRED)

add_library(patchbay STATIC
    src/core.cpp
    src/core_client_admission.cpp
    src/core_sources.cpp
)
add_library(patchbay::patchbay ALIAS patchbay)

target_compile_features(patchbay PUBLIC cxx_std_20)
target_link_libraries(patchbay PRIVATE Threads::Threads)
target_include_directories(patchbay PUBLIC
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>"
    "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>"
)

install(DIRECTORY include/patchbay
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
    FILES_MATCHING PATTERN "*.hpp"
)
install(TARGETS patchbay EXPORT patchbay_targets
    ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}"
)
install(EXPORT patchbay_targets
    FILE patchbay-targets.cmake
    NAMESPACE patchbay::
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/patchbay"
)
install(FILES cmake/patchbay-config.cmake
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/patchbay"
)

option(PATCHBAY_BUILD_TESTS "Build Patchbay regression tests" OFF)
option(PATCHBAY_BUILD_TRANSPORT "Build the private gRPC peer control transport" OFF)
if(PATCHBAY_BUILD_TRANSPORT)
    include(cmake/patchbay-grpc.cmake)
    add_subdirectory(src/transport)
endif()

if(PATCHBAY_BUILD_TESTS)
    enable_testing()
    add_executable(patchbay_admission_tests tests/admission.cpp)
    target_link_libraries(patchbay_admission_tests PRIVATE patchbay::patchbay)
    add_test(NAME patchbay_admission COMMAND patchbay_admission_tests)
    set_tests_properties(patchbay_admission PROPERTIES TIMEOUT 30)
endif()
