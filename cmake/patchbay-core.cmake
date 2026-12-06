#[[
build the same in-memory implementation for the installed library and the
standalone transport probes that replay replicated source state.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

function(patchbay_add_core target)
    set(root "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/..")
    add_library("${target}" STATIC
        "${root}/src/core.cpp"
        "${root}/src/core_client_admission.cpp"
        "${root}/src/core_sources.cpp"
    )
    find_package(Threads REQUIRED)
    target_compile_features("${target}" PUBLIC cxx_std_20)
    set_target_properties("${target}" PROPERTIES CXX_EXTENSIONS OFF)
    target_link_libraries("${target}" PRIVATE Threads::Threads)
    target_include_directories("${target}" PUBLIC "$<BUILD_INTERFACE:${root}/include>")
endfunction()
