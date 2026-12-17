cmake_minimum_required(VERSION 3.28)
project(Cipple__ LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Changes to the overlay affect both the NuRaft library and its public headers.
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
        vcpkg-configuration.json
        ports/nuraft/vcpkg.json
        ports/nuraft/portfile.cmake
        ports/nuraft/fix-build-compatibility-issues.patch
        ports/nuraft/bound-rpc-sessions.patch
        ports/nuraft/check-prevote-log.patch)

find_package(Boost CONFIG REQUIRED COMPONENTS asio)
find_package(unofficial-sqlite3 CONFIG REQUIRED)

# The pinned vcpkg port disables TLS on Windows, but its NuRaftConfig.cmake
# still looks for OpenSSL. Import the port's exported static target directly.
include("${VCPKG_INSTALLED_DIR}/${VCPKG_TARGET_TRIPLET}/share/nuraft/NuRaftTargets.cmake")

enable_testing()

add_subdirectory(common)
add_subdirectory(server)
add_subdirectory(client)
add_subdirectory(tests)
add_subdirectory(bench)

if (MSVC)
    # Keep arguments and filenames in UTF-8 even on localized Windows systems.
    foreach (program IN ITEMS cipple_server cipple_client cipple_bench)
        target_sources(${program} PRIVATE cmake/utf8.manifest)
    endforeach ()
    foreach (target IN ITEMS
            cipple_common
            cipple_server_lib
            cipple_client_lib
            cipple_server
            cipple_client
            cipple_tests
            cipple_bench
    )
        target_compile_options(${target} PRIVATE /utf-8)
        target_compile_definitions(${target} PRIVATE _WIN32_WINNT=0x0A00)
    endforeach ()
endif ()

include(cmake/install.cmake)
