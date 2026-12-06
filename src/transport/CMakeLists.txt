#[[
build the private peer control transport and its generated bindings.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

add_library(patchbay_peer_transport STATIC peer_control_transport.cpp)
patchbay_add_grpc_schema(patchbay_peer_transport peer_control.proto)
target_include_directories(patchbay_peer_transport PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}"
    "${CMAKE_CURRENT_SOURCE_DIR}/../../include"
)
