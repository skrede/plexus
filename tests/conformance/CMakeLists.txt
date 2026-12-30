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
    # The serial adapter's pseudo-terminal comes from openpty(3), which lives in libutil and is POSIX-only.
    if(NOT WIN32)
        target_link_libraries(test_transport_conformance PRIVATE util)
    endif()
    if(PLEXUS_ENABLE_CRYPTO_BACKEND)
        target_sources(test_transport_conformance PRIVATE $<TARGET_OBJECTS:plexus-crypto>)
        target_link_libraries(test_transport_conformance PRIVATE plexus::crypto)
        target_compile_definitions(test_transport_conformance PRIVATE PLEXUS_HAVE_CRYPTO)
    endif()
endif()
# The lwIP adapter runs over the seam tests' loopback sockets, which are POSIX-only.
if(NOT WIN32)
    target_link_libraries(test_transport_conformance PRIVATE plexus::freertos)
    target_compile_definitions(test_transport_conformance PRIVATE PLEXUS_HAVE_LWIP_HOST_RIG)
endif()

plexus_add_catch_test(test_conformance_kit
    SOURCES test_conformance_kit.cpp test_conformance_kit_token.cpp test_model_transport.cpp
    LINKS plexus::core plexus::inproc plexus::testing)
