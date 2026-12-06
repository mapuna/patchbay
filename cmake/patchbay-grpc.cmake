#[[
find compatible protobuf and grpc libraries and code generators, then
generate the bindings for each peer transport or test target.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
]]

find_package(Protobuf CONFIG QUIET)
if(NOT TARGET protobuf::libprotobuf)
    find_package(Protobuf REQUIRED MODULE)
endif()

find_package(gRPC 1.84 CONFIG QUIET)
if(TARGET gRPC::grpc++)
    set(patchbay_grpc_library gRPC::grpc++)
else()
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(patchbay_grpc REQUIRED IMPORTED_TARGET "grpc++>=1.84")
    set(patchbay_grpc_library PkgConfig::patchbay_grpc)
endif()

if(NOT TARGET protobuf::protoc)
    find_program(PATCHBAY_PROTOC NAMES protoc REQUIRED)
    add_executable(protobuf::protoc IMPORTED)
    set_target_properties(protobuf::protoc PROPERTIES IMPORTED_LOCATION "${PATCHBAY_PROTOC}")
endif()

if(NOT TARGET gRPC::grpc_cpp_plugin)
    find_program(PATCHBAY_GRPC_CPP_PLUGIN NAMES grpc_cpp_plugin REQUIRED)
    add_executable(gRPC::grpc_cpp_plugin IMPORTED)
    set_target_properties(gRPC::grpc_cpp_plugin PROPERTIES IMPORTED_LOCATION "${PATCHBAY_GRPC_CPP_PLUGIN}")
endif()

function(patchbay_add_grpc_schema target schema)
    get_filename_component(schema_path "${schema}" ABSOLUTE)
    get_filename_component(schema_dir "${schema_path}" DIRECTORY)
    get_filename_component(schema_name "${schema_path}" NAME_WE)
    set(generated_dir "${CMAKE_CURRENT_BINARY_DIR}/${target}-generated")
    file(MAKE_DIRECTORY "${generated_dir}")
    set(generated_files
        "${generated_dir}/${schema_name}.pb.cc"
        "${generated_dir}/${schema_name}.pb.h"
        "${generated_dir}/${schema_name}.grpc.pb.cc"
        "${generated_dir}/${schema_name}.grpc.pb.h"
    )
    add_custom_command(
        OUTPUT ${generated_files}
        COMMAND protobuf::protoc
            "--proto_path=${schema_dir}"
            "--cpp_out=${generated_dir}"
            "--grpc_out=${generated_dir}"
            "--plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
            "${schema_path}"
        DEPENDS "${schema_path}" protobuf::protoc gRPC::grpc_cpp_plugin
        VERBATIM
    )
    target_sources("${target}" PRIVATE ${generated_files})
    target_compile_features("${target}" PUBLIC cxx_std_20)
    set_target_properties("${target}" PROPERTIES CXX_EXTENSIONS OFF)
    target_include_directories("${target}" SYSTEM PUBLIC "$<BUILD_INTERFACE:${generated_dir}>")
    target_link_libraries("${target}" PUBLIC ${patchbay_grpc_library} protobuf::libprotobuf)
endfunction()
