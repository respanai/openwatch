cmake_minimum_required(VERSION 3.16)
project(openwatch_cpp VERSION 0.1.0 LANGUAGES CXX)
# CMake package compatibility uses the numeric version. Preserve the full SDK tag at runtime.
set(OPENWATCH_SDK_VERSION "${PROJECT_VERSION}-alpha.10")

if(POLICY CMP0077)
    cmake_policy(SET CMP0077 NEW)
endif()

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(_openwatch_is_top_level ON)
else()
    set(_openwatch_is_top_level OFF)
endif()

# Ensure older third-party CMakeLists.txt files configure cleanly on CMake 4.x.
if(NOT DEFINED CMAKE_POLICY_VERSION_MINIMUM)
    set(CMAKE_POLICY_VERSION_MINIMUM 3.5)
endif()

# Auto-discover Homebrew OpenSSL 3 on macOS if OPENSSL_ROOT_DIR is not already set.
if(APPLE AND NOT DEFINED OPENSSL_ROOT_DIR AND NOT DEFINED ENV{OPENSSL_ROOT_DIR})
    foreach(_ow_openssl_candidate
        "/opt/homebrew/opt/openssl@3"
        "/usr/local/opt/openssl@3"
        "/opt/homebrew/opt/openssl"
        "/usr/local/opt/openssl"
    )
        if(EXISTS "${_ow_openssl_candidate}/include/openssl/ssl.h")
            set(OPENSSL_ROOT_DIR "${_ow_openssl_candidate}" CACHE PATH "OpenSSL root directory")
            list(PREPEND CMAKE_PREFIX_PATH "${_ow_openssl_candidate}")
            break()
        endif()
    endforeach()
endif()

find_package(Threads REQUIRED)
find_package(CURL 7.62 REQUIRED)
find_package(OpenSSL REQUIRED)

include(FetchContent)
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

# 1. nlohmann/json (header-only, pinned by commit for v3.11.3)
find_package(nlohmann_json 3.11.0 CONFIG QUIET)
if(NOT nlohmann_json_FOUND)
    set(JSON_BuildTests OFF)
    set(JSON_Install OFF)
    FetchContent_Declare(
        nlohmann_json
        GIT_REPOSITORY https://github.com/nlohmann/json.git
        GIT_TAG 9cca280a4d0ccf0c08f47a99aa71d1b0e52f8d03
    )
    FetchContent_MakeAvailable(nlohmann_json)
endif()

# 2. machinezone/IXWebSocket (HTTPS REST + WSS WebSocket, pinned by commit for v11.4.5)
find_package(ixwebsocket CONFIG QUIET)
if(NOT ixwebsocket_FOUND)
    set(USE_TLS ON)
    set(USE_OPEN_SSL ON)
    set(USE_SECURE_TRANSPORT OFF)
    set(USE_MBED_TLS OFF)
    set(USE_ZLIB OFF)
    set(IXWEBSOCKET_INSTALL ON)
    FetchContent_Declare(
        ixwebsocket
        GIT_REPOSITORY https://github.com/machinezone/IXWebSocket.git
        GIT_TAG c5a02f1066fb0fde48f80f51178429a27f689a39
    )
    FetchContent_MakeAvailable(ixwebsocket)
endif()

# Generate version header from CMake project version
set(_openwatch_generated_include_dir "${CMAKE_CURRENT_BINARY_DIR}/generated/include")
configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/include/openwatch/version.hpp.in"
    "${_openwatch_generated_include_dir}/openwatch/version.hpp"
    @ONLY
)

# Pure C++17 static library
add_library(openwatch STATIC
    src/vp9.cpp
    src/replay_buffer.cpp
    src/engine.cpp
    src/client.cpp
    src/watch.cpp
    src/http.cpp
    src/protocol.cpp
    src/vp9_source.cpp
)
add_library(openwatch::openwatch ALIAS openwatch)
include(cmake/Media.cmake)
openwatch_install_media()

target_include_directories(openwatch
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<BUILD_INTERFACE:${_openwatch_generated_include_dir}>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

target_link_libraries(openwatch
    PUBLIC
        Threads::Threads
    PRIVATE
        $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
        ixwebsocket::ixwebsocket
        CURL::libcurl
        OpenSSL::SSL
        OpenSSL::Crypto
)

target_compile_features(openwatch PUBLIC cxx_std_17)
set_target_properties(openwatch PROPERTIES CXX_EXTENSIONS OFF)

if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(openwatch PRIVATE -Wall -Wextra -Wpedantic)
endif()

# Examples (default ON when top-level, OFF when used as a subproject)
option(OPENWATCH_BUILD_EXAMPLES "Build OpenWatch C++ examples" ${_openwatch_is_top_level})
if(OPENWATCH_BUILD_EXAMPLES)
    add_executable(basic_stream examples/basic_stream.cpp)
    target_link_libraries(basic_stream PRIVATE openwatch::openwatch)

    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND)
        pkg_check_modules(GSTREAMER QUIET IMPORTED_TARGET gstreamer-1.0 gstreamer-app-1.0)
        if(GSTREAMER_FOUND)
            add_executable(gstreamer_stream examples/gstreamer_stream.cpp)
            target_link_libraries(gstreamer_stream PRIVATE openwatch::openwatch PkgConfig::GSTREAMER)
        endif()
    endif()
endif()

# Tests (default ON when top-level, OFF when used as a subproject)
option(OPENWATCH_BUILD_TESTS "Build OpenWatch C++ tests" ${_openwatch_is_top_level})
if(OPENWATCH_BUILD_TESTS)
    enable_testing()
    add_executable(test_openwatch tests/test_openwatch.cpp)
    add_executable(watch_e2e EXCLUDE_FROM_ALL tests/watch_e2e.cpp)
    target_link_libraries(watch_e2e PRIVATE openwatch::openwatch)
    target_link_libraries(test_openwatch PRIVATE nlohmann_json::nlohmann_json openwatch::openwatch ixwebsocket::ixwebsocket)
    target_compile_definitions(test_openwatch PRIVATE
        OPENWATCH_SPEC_DIR="${CMAKE_CURRENT_SOURCE_DIR}/../spec"
    )
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
        target_compile_options(test_openwatch PRIVATE -Wall -Wextra)
    endif()
    add_test(NAME openwatch_cpp_tests COMMAND test_openwatch)
endif()

# Install & CMake package export rules
install(TARGETS openwatch
    EXPORT openwatchTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
install(DIRECTORY include/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    FILES_MATCHING PATTERN "*.hpp"
)
install(FILES "${_openwatch_generated_include_dir}/openwatch/version.hpp"
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}/openwatch"
)
install(EXPORT openwatchTargets
    FILE openwatchTargets.cmake
    NAMESPACE openwatch::
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/openwatch"
)

configure_package_config_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/openwatchConfig.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/openwatchConfig.cmake"
    INSTALL_DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/openwatch"
)
write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/openwatchConfigVersion.cmake"
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)
install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/openwatchConfig.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/openwatchConfigVersion.cmake"
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/openwatch"
)
