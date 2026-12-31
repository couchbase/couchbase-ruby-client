cmake_minimum_required(VERSION 3.20)
project(ruby_client LANGUAGES CXX)

if(RUBY_HDR_DIR)
  set(RUBY_INCLUDE_DIR ${RUBY_HDR_DIR} ${RUBY_ARCH_HDR_DIR})
else()
  find_package(Ruby 3.0.0 REQUIRED)
  message(STATUS "RUBY_VERSION: ${RUBY_VERSION}")
  message(STATUS "RUBY_EXECUTABLE: ${RUBY_EXECUTABLE}")
endif()

add_subdirectory(couchbase)

if(NOT EXT_GIT_REVISION)
  find_program(GIT git)
  if(GIT)
    execute_process(
      COMMAND git rev-parse HEAD
      WORKING_DIRECTORY ${PROJECT_SOURCE_DIR}
      OUTPUT_STRIP_TRAILING_WHITESPACE
      OUTPUT_VARIABLE EXT_GIT_REVISION)
  else()
    set(EXT_GIT_REVISION "unknown")
  endif()
endif()
configure_file(${PROJECT_SOURCE_DIR}/ext_build_version.hxx.in ${PROJECT_BINARY_DIR}/generated/ext_build_version.hxx
               @ONLY)
file(
  GENERATE
  OUTPUT ${PROJECT_BINARY_DIR}/generated/ext_build_info.hxx
  CONTENT
    "
#pragma once
constexpr auto RUBY_LIBRUBYARG = \"${RUBY_LIBRUBYARG}\";
constexpr auto RUBY_INCLUDE_DIR = \"${RUBY_INCLUDE_DIR}\";
constexpr auto RUBY_LIBRARY_DIR = \"${RUBY_LIBRARY_DIR}\";
")

message(STATUS "RUBY_LIBRUBYARG: ${RUBY_LIBRUBYARG}")
message(STATUS "RUBY_INCLUDE_DIR: ${RUBY_INCLUDE_DIR}")
message(STATUS "RUBY_LIBRARY_DIR: ${RUBY_LIBRARY_DIR}")

add_library(
  couchbase SHARED
  couchbase.cxx
  rcb_analytics.cxx
  rcb_backend.cxx
  rcb_buckets.cxx
  rcb_collections.cxx
  rcb_conversational_query.cxx
  rcb_crud.cxx
  rcb_diagnostics.cxx
  rcb_exceptions.cxx
  rcb_extras.cxx
  rcb_logger.cxx
  rcb_multi.cxx
  rcb_query.cxx
  rcb_range_scan.cxx
  rcb_scheduler.cxx
  rcb_search.cxx
  rcb_users.cxx
  rcb_utils.cxx
  rcb_version.cxx
  rcb_views.cxx
  rcb_observability.cxx
  rcb_hdr_histogram.cxx)
target_include_directories(couchbase PRIVATE ${PROJECT_BINARY_DIR}/generated)
target_include_directories(
  couchbase
  PRIVATE SYSTEM
          ${RUBY_INCLUDE_DIR}
          ${PROJECT_SOURCE_DIR}/couchbase
          ${PROJECT_BINARY_DIR}/couchbase/generated
          ${PROJECT_SOURCE_DIR}/couchbase/third_party/cxx_function
          ${PROJECT_SOURCE_DIR}/couchbase/third_party/expected/include)
target_link_libraries(
  couchbase
  PRIVATE couchbase_cxx_client_static_intermediate
          Microsoft.GSL::GSL
          asio
          taocpp::json
          spdlog::spdlog
          hdr_histogram_static
          snappy)
if(RUBY_LIBRUBY)
  target_link_directories(couchbase PRIVATE "${RUBY_LIBRARY_DIR}")
  if(MINGW)
    # The Ruby import library exports connect, socket, setsockopt and the other Winsock names as
    # aliases of its rb_w32_* wrappers, which take CRT descriptors. Linked first, it captures asio's
    # calls, and every connect on a WSASocketW handle fails with WSAENOTSOCK.
    target_link_libraries(couchbase PRIVATE ws2_32 "${RUBY_LIBRUBY}")
  else()
    target_link_libraries(couchbase PRIVATE "${RUBY_LIBRUBY}")
  endif()
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES ".*Clang")
  target_compile_options(couchbase PRIVATE -fdeclspec)
endif()

if(APPLE)
  target_link_libraries(couchbase PRIVATE -Wl,-undefined,dynamic_lookup)
endif()

if(UNIX AND NOT APPLE)
  # Keep symbols from statically linked archives (libstdc++/libgcc when
  # COUCHBASE_CXX_CLIENT_STATIC_STDLIB is on, BoringSSL, etc.) private to this
  # extension. Ruby loads extensions with RTLD_GLOBAL, so exporting them lets a
  # second copy of libstdc++ interpose on other C++ extensions in the process.
  target_link_options(couchbase PRIVATE "LINKER:--exclude-libs,ALL")
endif()
