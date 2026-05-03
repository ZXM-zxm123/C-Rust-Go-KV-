cmake_minimum_required(VERSION 3.15)
project(kv-proxy)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(libuv REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(Protobuf REQUIRED)

include_directories(include)

add_library(resp_parser STATIC
    src/resp_parser.cpp
)

add_executable(kv-proxy
    src/main.cpp
    src/server.cpp
    src/routing.cpp
    src/storage_client.cpp
)

target_link_libraries(kv-proxy
    resp_parser
    libuv::uv
    gRPC::grpc++
    protobuf::libprotobuf
)

add_custom_command(
    OUTPUT ${CMAKE_CURRENT_BINARY_DIR}/kv.pb.cc ${CMAKE_CURRENT_BINARY_DIR}/kv.grpc.pb.cc
    COMMAND protobuf::protoc
    ARGS --grpc_out=${CMAKE_CURRENT_BINARY_DIR}
         --cpp_out=${CMAKE_CURRENT_BINARY_DIR}
         -I${CMAKE_SOURCE_DIR}/../proto
         --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
         ${CMAKE_SOURCE_DIR}/../proto/kv.proto
    DEPENDS ${CMAKE_SOURCE_DIR}/../proto/kv.proto
)

add_library(kv_proto STATIC
    ${CMAKE_CURRENT_BINARY_DIR}/kv.pb.cc
    ${CMAKE_CURRENT_BINARY_DIR}/kv.grpc.pb.cc
)

target_include_directories(kv_proto PUBLIC ${CMAKE_CURRENT_BINARY_DIR})
target_link_libraries(kv_proto gRPC::grpc++ protobuf::libprotobuf)
target_link_libraries(kv-proxy kv_proto)