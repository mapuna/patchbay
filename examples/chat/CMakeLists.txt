#[[
build the text chat example as an external consumer of the installed
patchbay library. compile the publisher, cluster worker and terminal
client as separate executables for the linux demonstration.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

cmake_minimum_required(VERSION 3.20)
project(patchbay_chat VERSION 0.2.0 LANGUAGES CXX)

find_package(patchbay "${PROJECT_VERSION}" EXACT CONFIG REQUIRED COMPONENTS cluster)

add_executable(chat-origin chat_origin.cpp)
add_executable(chat-node chat_node.cpp)
add_executable(chat chat_client.cpp)

target_link_libraries(chat-origin PRIVATE patchbay::patchbay)
target_link_libraries(chat-node PRIVATE patchbay::cluster)
target_link_libraries(chat PRIVATE patchbay::patchbay)

foreach(target IN ITEMS chat-origin chat-node chat)
    set_target_properties("${target}" PROPERTIES CXX_EXTENSIONS OFF)
    target_compile_options("${target}" PRIVATE -Wall -Wextra -Wpedantic)
endforeach()

include(CTest)
if(BUILD_TESTING)
    add_executable(chat-state-test chat_state_test.cpp)
    target_link_libraries(chat-state-test PRIVATE patchbay::patchbay)
    set_target_properties(chat-state-test PROPERTIES CXX_EXTENSIONS OFF)
    add_test(NAME chat_state COMMAND chat-state-test)
endif()
