#[[
build the text chat example as an external consumer of the installed
patchbay library. compile the publisher, cluster worker and terminal
client as separate executables for the linux demonstration.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

cmake_minimum_required(VERSION 3.20)
project(patchbay_chat VERSION 0.5.0 LANGUAGES CXX)

find_package(patchbay 0.4.0 EXACT CONFIG REQUIRED COMPONENTS cluster)

add_executable(chat-origin chat_origin.cpp)
add_executable(chat-node chat_node.cpp)
add_executable(chat chat_client.cpp)
set(CHAT_PROGRAMS chat-origin chat-node chat)

target_link_libraries(chat-origin PRIVATE patchbay::patchbay)
target_link_libraries(chat-node PRIVATE patchbay::cluster)
target_link_libraries(chat PRIVATE patchbay::patchbay)

option(PATCHBAY_CHAT_PRIVATE "Enable the experimental private chat client" OFF)
option(PATCHBAY_CHAT_MIX "Enable the optional Patchbay mix transport" OFF)
if(PATCHBAY_CHAT_MIX AND NOT PATCHBAY_CHAT_PRIVATE)
    message(FATAL_ERROR "PATCHBAY_CHAT_MIX requires PATCHBAY_CHAT_PRIVATE")
endif()
if(PATCHBAY_CHAT_PRIVATE)
    find_package(OpenSSL 3.5 REQUIRED COMPONENTS Crypto SSL)
    find_package(unofficial-sodium CONFIG REQUIRED)
    target_compile_definitions(chat PRIVATE PATCHBAY_CHAT_PRIVATE)
    target_link_libraries(chat PRIVATE OpenSSL::SSL unofficial-sodium::sodium)
    add_executable(chat-entry chat_entry.cpp)
    add_executable(chat-gateway chat_gateway.cpp)
    target_link_libraries(chat-entry PRIVATE patchbay::patchbay)
    target_link_libraries(chat-gateway PRIVATE patchbay::patchbay OpenSSL::SSL unofficial-sodium::sodium)
    list(APPEND CHAT_PROGRAMS chat-entry chat-gateway)
endif()

if(PATCHBAY_CHAT_MIX)
    find_package(patchbay 0.4.0 EXACT CONFIG REQUIRED COMPONENTS anonymity)
    target_compile_definitions(chat PRIVATE PATCHBAY_CHAT_MIX)
    target_link_libraries(chat PRIVATE patchbay::anonymity)
    add_executable(chat-mix chat_mix.cpp)
    target_link_libraries(chat-mix PRIVATE patchbay::anonymity OpenSSL::Crypto unofficial-sodium::sodium)
    list(APPEND CHAT_PROGRAMS chat-mix)
endif()

foreach(target IN LISTS CHAT_PROGRAMS)
    set_target_properties("${target}" PROPERTIES CXX_EXTENSIONS OFF)
    target_compile_options("${target}" PRIVATE -Wall -Wextra -Wpedantic)
endforeach()

include(CTest)
if(BUILD_TESTING)
    add_executable(chat-state-test chat_state_test.cpp)
    target_link_libraries(chat-state-test PRIVATE patchbay::patchbay)
    set_target_properties(chat-state-test PROPERTIES CXX_EXTENSIONS OFF)
    add_test(NAME chat_state COMMAND chat-state-test)
    if(PATCHBAY_CHAT_MIX)
        add_executable(chat-mix-test chat_mix_test.cpp)
        target_link_libraries(chat-mix-test PRIVATE patchbay::anonymity OpenSSL::Crypto unofficial-sodium::sodium)
        set_target_properties(chat-mix-test PROPERTIES CXX_EXTENSIONS OFF)
        target_compile_options(chat-mix-test PRIVATE -Wall -Wextra -Wpedantic)
        add_test(NAME chat_mix COMMAND chat-mix-test)
    endif()
    if(PATCHBAY_CHAT_PRIVATE)
        add_executable(chat-ratchet-test chat_ratchet_test.cpp)
        target_link_libraries(chat-ratchet-test PRIVATE patchbay::patchbay OpenSSL::Crypto unofficial-sodium::sodium)
        set_target_properties(chat-ratchet-test PROPERTIES CXX_EXTENSIONS OFF)
        target_compile_options(chat-ratchet-test PRIVATE -Wall -Wextra -Wpedantic)
        add_test(NAME chat_ratchet COMMAND chat-ratchet-test)
    endif()
endif()
