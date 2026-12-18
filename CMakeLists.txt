cmake_minimum_required(VERSION 3.28)
project(Cipple__ LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Boost CONFIG REQUIRED COMPONENTS asio)
find_package(unofficial-sqlite3 CONFIG REQUIRED)

# Keep NuRaft's build options local and exclude its tests and install rules.
block()
    set(BUILD_EXAMPLES OFF)
    set(BUILD_TESTING OFF)
    set(CMAKE_CXX_STANDARD 11)
    add_subdirectory(third_party/nuraft EXCLUDE_FROM_ALL SYSTEM)
endblock()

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
