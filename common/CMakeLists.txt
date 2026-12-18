add_library(cipple_common STATIC
        uuid.cpp
        binary/buffer_reader.cpp
        binary/buffer_writer.cpp
        entity/configuration_state.cpp
        entity/configuration_write.cpp
        protocol/cluster/not_leader_response.cpp
        protocol/cluster/retry_response.cpp
        protocol/cluster/wrong_shard_response.cpp
        protocol/configuration/delete_request.cpp
        protocol/configuration/delete_response.cpp
        protocol/configuration/get_request.cpp
        protocol/configuration/get_response.cpp
        protocol/configuration/put_request.cpp
        protocol/configuration/put_response.cpp
        protocol/frame_codec.cpp
        protocol/heartbeat/heartbeat_request.cpp
        protocol/heartbeat/heartbeat_response.cpp
        protocol/membership/messages.cpp
        protocol/message.cpp
        protocol/message_decoder.cpp
        protocol/message_type.cpp
        protocol/subscription/dispatch_request.cpp
        protocol/subscription/dispatch_response.cpp
        protocol/subscription/subscribe_request.cpp
        protocol/subscription/subscribe_response.cpp
        protocol/subscription/unsubscribe_request.cpp
        protocol/subscription/unsubscribe_response.cpp
        sharding/shard_layout.cpp
        subscription/subscription_hub.cpp
        tcp/buffer_budget.cpp
        tcp/cluster_endpoint.cpp
        tcp/connector.cpp
        tcp/listener.cpp
        tcp/session.cpp
)

target_compile_features(cipple_common PUBLIC cxx_std_23)
target_include_directories(cipple_common PUBLIC
        "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>"
        "$<INSTALL_INTERFACE:include>"
        "$<INSTALL_INTERFACE:include/cipple>"
)
target_link_libraries(cipple_common PUBLIC "$<BUILD_INTERFACE:Boost::asio>")

# The installed SDK ships the header-only Boost components from this build.
# Match the public definitions of the pinned boost-asio-core target.
target_include_directories(cipple_common SYSTEM INTERFACE "$<INSTALL_INTERFACE:include/cipple/third_party>")
target_compile_definitions(cipple_common INTERFACE
        "$<INSTALL_INTERFACE:BOOST_ASIO_DISABLE_BOOST_DATE_TIME>"
        "$<INSTALL_INTERFACE:BOOST_ASIO_DISABLE_BOOST_CONTEXT_FIBER>"
        "$<INSTALL_INTERFACE:_WIN32_WINNT=0x0A00>"
)

if (MINGW)
    target_link_libraries(cipple_common PUBLIC ws2_32 mswsock)
endif ()
