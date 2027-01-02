cmake_minimum_required(VERSION 3.25)
project(arrow_mcp_hyperplane VERSION 2.4.0 LANGUAGES CXX)

# C++23 is what the code needs. C++26 is used where CMake lists it for the compiler, which takes a CMake newer
# than 3.28 and Clang 17 or GCC 14 at least. The program is the same with either.
if(NOT DEFINED CMAKE_CXX_STANDARD)
  if("cxx_std_26" IN_LIST CMAKE_CXX_COMPILE_FEATURES)
    set(CMAKE_CXX_STANDARD 26)
  else()
    set(CMAKE_CXX_STANDARD 23)
  endif()
endif()
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(ARROW_MCP_NATIVE "Tune for this machine's CPU. The binary may then not run on another." OFF)
option(ARROW_MCP_SANITIZE "Build with AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(ARROW_MCP_THREAD_SANITIZE "Build with ThreadSanitizer. Not together with ARROW_MCP_SANITIZE" OFF)
option(ARROW_MCP_COVERAGE "Count which lines the tests run, for gcov" OFF)
option(ARROW_MCP_WERROR "Treat compiler warnings as errors" OFF)

# Arrow 27 is the first release with Azure and Google Cloud Storage as modules of their own (S3 since 26).
# The server loads those at run time, the first time a URI needs one, so none of them is linked here.
find_package(Arrow 27 REQUIRED)
find_package(ArrowCompute REQUIRED)
find_package(Parquet REQUIRED)
find_package(ArrowDataset REQUIRED)
find_package(ArrowFlight REQUIRED)
find_package(AdbcDriverManager REQUIRED)
find_package(simdjson REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

add_library(arrow_mcp_options INTERFACE)
target_compile_options(arrow_mcp_options INTERFACE -Wall -Wextra -Wpedantic)
target_include_directories(arrow_mcp_options INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)

# simdjson is linked statically and kept out of the dynamic symbol table. Arrow's libparquet.so exports
# a copy of simdjson of its own, and a program that links both dynamically runs a mixture of the two.
# include/simdjson_private.hpp has the other half of this.
if(TARGET simdjson::simdjson_static)
  set(ARROW_MCP_SIMDJSON simdjson::simdjson_static)
else()
  get_target_property(ARROW_MCP_SIMDJSON_TYPE simdjson::simdjson TYPE)
  if(NOT ARROW_MCP_SIMDJSON_TYPE STREQUAL "STATIC_LIBRARY")
    message(FATAL_ERROR "simdjson was found as a shared library only. A static one is needed: libparquet exports its own simdjson, and the two must not mix.")
  endif()
  set(ARROW_MCP_SIMDJSON simdjson::simdjson)
endif()
target_link_libraries(arrow_mcp_options INTERFACE ${ARROW_MCP_SIMDJSON})
target_compile_options(arrow_mcp_options INTERFACE -fvisibility=hidden -fvisibility-inlines-hidden)  # these are programs: nothing of theirs is for others to bind to
if(NOT APPLE)
  target_link_options(arrow_mcp_options INTERFACE LINKER:--exclude-libs,ALL)
endif()
if(ARROW_MCP_NATIVE)
  target_compile_options(arrow_mcp_options INTERFACE -march=native)
endif()
if(ARROW_MCP_SANITIZE)
  target_compile_options(arrow_mcp_options INTERFACE -fsanitize=address,undefined -fno-omit-frame-pointer)
  target_link_options(arrow_mcp_options INTERFACE -fsanitize=address,undefined)
endif()
if(ARROW_MCP_THREAD_SANITIZE)
  # Arrow and gRPC are not built this way, so it sees only the threads of this program itself: good for the unit tests,
  # and of little use for the server, whose threads mostly run inside those libraries. Run the tests with
  # ARROW_DEFAULT_MEMORY_POOL=system: it does not see Arrow's own allocator, and reports races that are none.
  target_compile_options(arrow_mcp_options INTERFACE -fsanitize=thread -fno-omit-frame-pointer)
  target_link_options(arrow_mcp_options INTERFACE -fsanitize=thread)
endif()
if(ARROW_MCP_COVERAGE)
  # Optimized a little, so that the tests take as long as they do elsewhere. A process that is killed writes no counts.
  # The counts are updated atomically: the server has many threads, and two that count one line at a time would
  # otherwise lose counts, or leave one that is below zero and that no report can be made of.
  target_compile_options(arrow_mcp_options INTERFACE --coverage -fprofile-update=atomic -Og -g)
  target_compile_definitions(arrow_mcp_options INTERFACE ARROW_MCP_COVERAGE)
  target_link_options(arrow_mcp_options INTERFACE --coverage)
endif()
if(ARROW_MCP_WERROR)
  target_compile_options(arrow_mcp_options INTERFACE -Werror)
endif()

# The page that a host of MCP Apps shows beside a result is compiled in, byte for byte.
set(ARROW_MCP_TABLE_PAGE ${CMAKE_CURRENT_BINARY_DIR}/generated/table_page.inc)
add_custom_command(
  OUTPUT ${ARROW_MCP_TABLE_PAGE}
  COMMAND ${CMAKE_COMMAND} -DINPUT=${CMAKE_CURRENT_SOURCE_DIR}/ui/table.html -DOUTPUT=${ARROW_MCP_TABLE_PAGE} -P ${CMAKE_CURRENT_SOURCE_DIR}/cmake/embed.cmake
  DEPENDS ui/table.html cmake/embed.cmake
  COMMENT "Writing ui/table.html as a C++ array"
  VERBATIM)

add_executable(arrow_mcp_server src/arrow_mcp_server.cpp ${ARROW_MCP_TABLE_PAGE})
target_include_directories(arrow_mcp_server PRIVATE ${CMAKE_CURRENT_BINARY_DIR}/generated)
target_compile_definitions(arrow_mcp_server PRIVATE ARROW_MCP_SERVER_VERSION="${PROJECT_VERSION}")
target_link_libraries(
  arrow_mcp_server
  PRIVATE arrow_mcp_options
          ArrowFlight::arrow_flight_shared
          ArrowDataset::arrow_dataset_shared
          Parquet::parquet_shared
          ArrowCompute::arrow_compute_shared
          Arrow::arrow_shared
          AdbcDriverManager::adbc_driver_manager_shared
          OpenSSL::Crypto
          Threads::Threads)

include(CTest)
if(BUILD_TESTING)
  add_executable(test_jsonld_arrow tests/test_jsonld_arrow.cpp)
  target_link_libraries(test_jsonld_arrow PRIVATE arrow_mcp_options Arrow::arrow_shared OpenSSL::Crypto)
  add_test(NAME jsonld_arrow COMMAND test_jsonld_arrow)

  add_executable(test_adbc_ingest tests/test_adbc_ingest.cpp)
  target_link_libraries(test_adbc_ingest PRIVATE arrow_mcp_options ArrowFlight::arrow_flight_shared ArrowCompute::arrow_compute_shared Arrow::arrow_shared
                                                 AdbcDriverManager::adbc_driver_manager_shared OpenSSL::Crypto Threads::Threads)
  add_test(NAME adbc_ingest COMMAND test_adbc_ingest)

  add_executable(test_result_limits tests/test_result_limits.cpp)
  target_link_libraries(test_result_limits PRIVATE arrow_mcp_options ArrowCompute::arrow_compute_shared Arrow::arrow_shared Threads::Threads)
  add_test(NAME result_limits COMMAND test_result_limits)

  # Not a test by itself: cpp/tests/test_limits.py has the server load it.
  add_library(noisy_driver MODULE tests/noisy_driver.cpp)
  target_include_directories(noisy_driver PRIVATE $<TARGET_PROPERTY:AdbcDriverManager::adbc_driver_manager_shared,INTERFACE_INCLUDE_DIRECTORIES>)
endif()

include(GNUInstallDirs)
install(TARGETS arrow_mcp_server RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
