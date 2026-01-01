cmake_minimum_required(VERSION 3.14)
project(mpmc_ringbuffer CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Release build by default
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

# Compiler flags
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
    set(CMAKE_CXX_FLAGS_RELEASE "-O3 -march=native -DNDEBUG")
    set(CMAKE_CXX_FLAGS_DEBUG "-g -O0 -fsanitize=thread")
    set(CMAKE_EXE_LINKER_FLAGS_DEBUG "-fsanitize=thread")
elseif(MSVC)
    set(CMAKE_CXX_FLAGS_RELEASE "/O2 /DNDEBUG")
endif()

# Test executable
add_executable(test_mpmc test_mpmc.cpp)

# Link pthread on Unix
if(UNIX)
    find_package(Threads REQUIRED)
    target_link_libraries(test_mpmc Threads::Threads)
endif()

# Header-only library target
add_library(mpmc_ringbuffer INTERFACE)
target_include_directories(mpmc_ringbuffer INTERFACE ${CMAKE_CURRENT_SOURCE_DIR})

# Shared memory producer
add_executable(shm_producer shm_producer.cpp)
if(UNIX)
    target_link_libraries(shm_producer Threads::Threads)
    if(NOT APPLE)
        target_link_libraries(shm_producer rt)
    endif()
endif()

# Shared memory consumer
add_executable(shm_consumer shm_consumer.cpp)
if(UNIX)
    target_link_libraries(shm_consumer Threads::Threads)
    if(NOT APPLE)
        target_link_libraries(shm_consumer rt)
    endif()
endif()
