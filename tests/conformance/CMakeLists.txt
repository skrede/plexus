if(NOT PLEXUS_BUILD_TESTS)
    return()
endif()

set(PLEXUS_TEST_PREFIX "conformance.")

plexus_add_catch_test(test_transport_conformance
    SOURCES test_transport_conformance.cpp
    LINKS plexus::core plexus::inproc plexus::testing)

plexus_add_catch_test(test_conformance_kit
    SOURCES test_conformance_kit.cpp
    LINKS plexus::core plexus::inproc plexus::testing)
