cmake_minimum_required(VERSION 3.15)
project(ring_buffer CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Threads (pulls in -pthread on Linux/macOS toolchains).
find_package(Threads REQUIRED)

add_executable(mpsc_example mpsc_example.cpp ring_buffer.hpp)
target_link_libraries(mpsc_example PRIVATE Threads::Threads)

add_executable(mpsc_blocking_example
        mpsc_blocking_example.cpp
        ring_buffer.hpp
        event_count.hpp
        blocking_ring_buffer.hpp)
target_link_libraries(mpsc_blocking_example PRIVATE Threads::Threads)
