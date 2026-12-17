# Export a relocatable client SDK. The server's SQLite and NuRaft targets
# are linked into the executables and are not dependencies of SDK consumers.
set_target_properties(cipple_common PROPERTIES EXPORT_NAME common)
set_target_properties(cipple_client_lib PROPERTIES EXPORT_NAME client)
install(TARGETS cipple_client_lib cipple_common EXPORT CippleTargets ARCHIVE DESTINATION lib)
install(EXPORT CippleTargets FILE CippleConfig.cmake NAMESPACE Cipple:: DESTINATION lib/cmake/Cipple)
install(FILES client/src/client.hpp DESTINATION include/cipple)
install(FILES client/src/subscription/subscription.hpp DESTINATION include/cipple/subscription)
install(DIRECTORY common/ DESTINATION include/cipple FILES_MATCHING PATTERN "*.hpp")

set(dependencies "${VCPKG_INSTALLED_DIR}/${VCPKG_TARGET_TRIPLET}")
install(DIRECTORY "${dependencies}/include/boost" DESTINATION include/cipple/third_party
        FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp" PATTERN "*.ipp")
foreach (dependency IN ITEMS boost-asio asio sqlite3 nuraft)
    install(FILES "${dependencies}/share/${dependency}/copyright" DESTINATION licenses
            RENAME "${dependency}.txt")
endforeach ()
install(FILES ports/nuraft/bound-rpc-sessions.patch ports/nuraft/check-prevote-log.patch
        ports/nuraft/fix-build-compatibility-issues.patch
        ports/nuraft/LICENSE-vcpkg.txt DESTINATION licenses/nuraft-patches)

install(TARGETS cipple_client cipple_server cipple_bench RUNTIME DESTINATION bin)
install(FILES examples/sdk/CMakeLists.txt examples/sdk/main.cpp DESTINATION examples/sdk)
configure_file(cmake/package-readme.md.in "${CMAKE_CURRENT_BINARY_DIR}/README.md" @ONLY)
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/README.md" DESTINATION .)
install(FILES doc/operations.md doc/behavior.md DESTINATION doc)
install(FILES scripts/demo.py DESTINATION scripts)
install(FILES bench/wire_driver.py DESTINATION bench)
install(FILES tests/acceptance/run_acceptance.py DESTINATION tests/acceptance)
install(DIRECTORY tests/acceptance/cipple_acceptance DESTINATION tests/acceptance
        FILES_MATCHING PATTERN "*.py" PATTERN "__pycache__" EXCLUDE)

set(CPACK_GENERATOR ZIP)
set(CPACK_PACKAGE_NAME "Cipple")
set(CPACK_PACKAGE_FILE_NAME "Cipple-windows-x64-${CMAKE_BUILD_TYPE}")
set(CPACK_PACKAGE_CHECKSUM SHA256)
include(CPack)
