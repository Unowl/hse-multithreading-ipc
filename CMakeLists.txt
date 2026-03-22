cmake_minimum_required(VERSION 3.16)

project(hw_5_mpsc_queue LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

enable_testing()

add_library(ipc_queue
    src/ipc_queue.cpp
)

target_include_directories(ipc_queue PUBLIC src)

add_executable(producer_demo src/producer_demo.cpp)
target_link_libraries(producer_demo PRIVATE ipc_queue)

add_executable(consumer_demo src/consumer_demo.cpp)
target_link_libraries(consumer_demo PRIVATE ipc_queue)

add_executable(mpsc_queue_integration_test tests/mpsc_queue_integration_test.cpp)

add_test(NAME mpsc_queue_integration_test COMMAND mpsc_queue_integration_test)
