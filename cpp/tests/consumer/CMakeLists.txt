cmake_minimum_required(VERSION 3.20)
project(openwatch_consumer LANGUAGES CXX)

# A consumer of the installed SDK only needs the public CMake target.
set(CMAKE_DISABLE_FIND_PACKAGE_nlohmann_json TRUE)
find_package(openwatch CONFIG REQUIRED)
add_executable(consumer main.cpp)
target_link_libraries(consumer PRIVATE openwatch::openwatch)
