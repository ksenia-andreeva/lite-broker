cmake_minimum_required(VERSION 3.16)
project(broker CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

set(SANITIZE "" CACHE STRING "build with -fsanitize=<value>: address|thread|undefined")

find_package(Threads REQUIRED)
find_package(SQLite3 REQUIRED)

add_library(broker_core STATIC
    src/core/util/Config.cpp
    src/core/util/Logger.cpp
    src/core/concurrency/ThreadPool.cpp
    src/core/net/Socket.cpp
    src/core/net/Framing.cpp
    src/core/net/TcpServer.cpp
    src/core/broker/Protocol.cpp
    src/core/broker/TopicRegistry.cpp
    src/core/broker/ConnectionHandler.cpp
    src/core/broker/BrokerServer.cpp
    src/core/broker/DeliveryTracker.cpp
    src/core/storage/Statement.cpp
    src/core/storage/Database.cpp
    src/core/storage/PersistenceManager.cpp
)

target_compile_options(broker_core PUBLIC -Wall -Wextra)
target_include_directories(broker_core PUBLIC src)
target_link_libraries(broker_core PUBLIC Threads::Threads SQLite::SQLite3)

if(SANITIZE)
    target_compile_options(broker_core PUBLIC
        -fsanitize=${SANITIZE} -fno-omit-frame-pointer -g)
    target_link_options(broker_core PUBLIC -fsanitize=${SANITIZE})
endif()

add_executable(broker_server src/server/main.cpp)
target_link_libraries(broker_server PRIVATE broker_core)

enable_testing()
add_executable(broker_tests
    tests/test_main.cpp
    tests/test_config.cpp
    tests/test_logger.cpp
    tests/test_queue.cpp
    tests/test_pool.cpp
    tests/test_net.cpp
    tests/test_protocol.cpp
    tests/test_topic_registry.cpp
    tests/test_connection_handler.cpp
    tests/test_database.cpp
    tests/test_persistence.cpp
    tests/test_broker_server.cpp
    tests/test_pending_buffer.cpp
    tests/test_delivery_tracker.cpp
    tests/test_e2e.cpp
)
target_link_libraries(broker_tests PRIVATE broker_core)
add_test(NAME broker_tests COMMAND broker_tests)

# Тестовые C++ клиенты (модельки) для проверки брокера и нагрузочных замеров.
add_executable(broker_load_client tools/load_client.cpp)
target_link_libraries(broker_load_client PRIVATE broker_core)
