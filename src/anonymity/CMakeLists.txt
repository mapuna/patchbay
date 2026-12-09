#[[
build and export the optional anonymity component independently of the
core and the cluster transport. link the packet crypto only here.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

find_package(unofficial-sodium CONFIG REQUIRED)

add_library(patchbay_anonymity STATIC mixer.cpp packet.cpp peer.cpp)
add_library(patchbay::anonymity ALIAS patchbay_anonymity)
target_compile_features(patchbay_anonymity PUBLIC cxx_std_20)
target_link_libraries(patchbay_anonymity PRIVATE unofficial-sodium::sodium OpenSSL::Crypto)
target_include_directories(patchbay_anonymity PUBLIC
    "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>"
    "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>"
)
set_target_properties(patchbay_anonymity PROPERTIES CXX_EXTENSIONS OFF EXPORT_NAME anonymity)

install(DIRECTORY "${PROJECT_SOURCE_DIR}/include/patchbay/anonymity"
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}/patchbay"
    FILES_MATCHING PATTERN "*.hpp"
)
install(TARGETS patchbay_anonymity EXPORT patchbay_anonymity_targets
    ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}"
)
install(EXPORT patchbay_anonymity_targets
    FILE patchbay-anonymity-targets.cmake NAMESPACE patchbay::
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/patchbay"
)
