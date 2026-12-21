if(NOT PLEXUS_BUILD_TESTS)
    return()
endif()

set(PLEXUS_TEST_PREFIX "conformance.")

plexus_add_catch_test(test_transport_conformance
    SOURCES test_transport_conformance.cpp
    LINKS plexus::core plexus::inproc plexus::testing)
if(PLEXUS_ENABLE_ASIO_BACKEND)
    target_link_libraries(test_transport_conformance PRIVATE plexus::asio)
    target_compile_definitions(test_transport_conformance PRIVATE PLEXUS_HAVE_ASIO)
endif()

plexus_add_catch_test(test_conformance_kit
    SOURCES test_conformance_kit.cpp
    LINKS plexus::core plexus::inproc plexus::testing)
