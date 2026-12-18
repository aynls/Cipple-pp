add_library(cipple_server_lib STATIC
        src/server.cpp
        src/membership/captain_registry.cpp
        src/server_limits.cpp
        src/raft/configuration_machine.cpp
        src/raft/raft_node.cpp
        src/raft/raft_options.cpp
        src/raft/raft_persistence.cpp
        src/raft/rpc_options.cpp
        src/raft/sha256.cpp
        src/raft/snapshot_exporter.cpp
        src/storage/configuration_limits.cpp
        src/storage/sqlite.cpp
        src/storage/sqlite_storage.cpp
        src/subscription/subscriptions.cpp
)

target_include_directories(cipple_server_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(cipple_server_lib
        PUBLIC cipple_common
        PRIVATE unofficial::sqlite3::sqlite3 NuRaft::static_lib bcrypt)

add_executable(cipple_server main.cpp)
target_link_libraries(cipple_server PRIVATE cipple_server_lib)
