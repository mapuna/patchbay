#[[
build the private peer control transport and generated bindings. add the
optional peer session authority when the build enables nuraft and sqlite.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

add_library(patchbay_peer_transport STATIC
    peer_control_node.cpp
    peer_control_service.cpp
    peer_control_transport.cpp
    peer_relay_pool.cpp
)
patchbay_add_grpc_schema(patchbay_peer_transport peer_control.proto)
target_include_directories(patchbay_peer_transport PUBLIC
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>"
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../../include>"
)

if(PATCHBAY_BUILD_PEER_RAFT OR PATCHBAY_BUILD_NURAFT_PROBE)
    find_package(NuRaft CONFIG REQUIRED)
    find_package(SQLite3 REQUIRED)
    find_package(Threads REQUIRED)
    if(TARGET SQLite3::SQLite3)
        set(patchbay_sqlite_target SQLite3::SQLite3)
    else()
        set(patchbay_sqlite_target SQLite::SQLite3)
    endif()
    add_library(patchbay_peer_raft STATIC
        cluster.cpp
        peer_raft_node.cpp
        peer_session_admission.cpp
        raft_sqlite_storage.cpp
    )
    target_link_libraries(patchbay_peer_raft PRIVATE
        patchbay_peer_transport
        NuRaft::static_lib
        ${patchbay_sqlite_target}
        Threads::Threads
    )
    target_link_libraries(patchbay_peer_raft PUBLIC patchbay)
    set_target_properties(patchbay_peer_raft PROPERTIES
        CXX_EXTENSIONS OFF
        EXPORT_NAME cluster
    )
    add_library(patchbay::cluster ALIAS patchbay_peer_raft)
    if(PATCHBAY_BUILD_PEER_RAFT AND NOT PATCHBAY_BUILD_NURAFT_PROBE)
        install(TARGETS patchbay_peer_raft patchbay_peer_transport
            EXPORT patchbay_cluster_targets
            ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}"
        )
        install(EXPORT patchbay_cluster_targets FILE patchbay-cluster-targets.cmake
            NAMESPACE patchbay::
            DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/patchbay"
        )
        configure_file(
            "${CMAKE_CURRENT_SOURCE_DIR}/../../cmake/patchbay-cluster-dependencies.cmake.in"
            "${CMAKE_CURRENT_BINARY_DIR}/patchbay-cluster-dependencies.cmake" @ONLY
        )
        install(FILES "${CMAKE_CURRENT_BINARY_DIR}/patchbay-cluster-dependencies.cmake"
            DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/patchbay"
        )
    else()
        target_link_libraries(patchbay_peer_raft PUBLIC patchbay_peer_transport)
    endif()
endif()
