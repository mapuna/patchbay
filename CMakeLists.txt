cmake_minimum_required(VERSION 3.20)
project(patchbay LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

include(GNUInstallDirs)

add_library(patchbay INTERFACE)
add_library(patchbay::patchbay ALIAS patchbay)

target_compile_features(patchbay INTERFACE cxx_std_20)
target_include_directories(patchbay INTERFACE
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>"
    "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>"
)

install(DIRECTORY include/patchbay
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
    FILES_MATCHING PATTERN "*.hpp"
)
install(TARGETS patchbay EXPORT patchbay_targets)
install(EXPORT patchbay_targets
    FILE patchbay-config.cmake
    NAMESPACE patchbay::
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/patchbay"
)
