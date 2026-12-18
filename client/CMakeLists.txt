add_library(cipple_client_lib STATIC
        src/client.cpp
        src/membership/captain.cpp
        src/subscription/configuration_cache.cpp
        src/connection/request_channel.cpp
        src/pending_requests.cpp
        src/subscription/relay_peers.cpp
        src/subscription/subscription.cpp
)

target_include_directories(cipple_client_lib PUBLIC "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/src>")
target_link_libraries(cipple_client_lib PUBLIC cipple_common)

add_executable(cipple_client main.cpp)
target_link_libraries(cipple_client PRIVATE cipple_client_lib)
