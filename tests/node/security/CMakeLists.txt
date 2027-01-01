plexus_add_catch_test(test_node_security_plumbing
    SOURCES test_node_security_plumbing.cpp test_node_security_events.cpp test_node_dropped_session.cpp
        test_node_lost_subscriber.cpp
    LINKS plexus::plexus plexus::inproc plexus::discovery)

plexus_add_catch_test(test_node_security_refusals
    SOURCES test_node_security_refusals.cpp test_node_credentials_refusals.cpp
    LINKS plexus::plexus plexus::inproc plexus::discovery)

if(NOT PLEXUS_ENABLE_CRYPTO_BACKEND)
    return()
endif()

# Each executable compiles the plexus-crypto objects in, as the crypto tests do, so no second asio-bearing archive
# enters the link.
plexus_add_catch_test(test_node_psk_inproc
    SOURCES test_node_psk_inproc.cpp test_node_psk_supersede.cpp test_node_psk_stale_wait.cpp test_node_psk_held.cpp
        test_node_psk_failed_tag.cpp $<TARGET_OBJECTS:plexus-crypto>
    LINKS plexus::crypto plexus::plexus plexus::inproc plexus::discovery
    INCLUDES ${PROJECT_SOURCE_DIR}/tests/integration/common)

plexus_add_catch_test(test_node_psk_stream
    SOURCES test_node_psk_stream.cpp $<TARGET_OBJECTS:plexus-crypto>
    LINKS plexus::crypto plexus::plexus plexus::inproc plexus::discovery plexus::testing)

plexus_add_catch_test(test_node_psk_tls
    SOURCES test_node_psk_tls.cpp $<TARGET_OBJECTS:plexus-crypto>
    LINKS plexus::crypto plexus::plexus plexus::inproc plexus::discovery plexus::testing
    INCLUDES ${PROJECT_SOURCE_DIR}/tests/integration/common)

plexus_add_catch_test(test_node_psk_refusals
    SOURCES test_node_psk_refusals.cpp $<TARGET_OBJECTS:plexus-crypto>
    LINKS plexus::crypto plexus::plexus plexus::inproc plexus::discovery)

# It runs the crypto tests' main(), which installs OpenSSL's allocator hooks before the library's first allocation.
plexus_add_catch_test(test_node_psk_seal_failure
    NO_MAIN
    SOURCES test_node_psk_seal_failure.cpp ${PROJECT_SOURCE_DIR}/tests/crypto/test_seal_failure_main.cpp $<TARGET_OBJECTS:plexus-crypto>
    LINKS plexus::crypto plexus::plexus plexus::inproc plexus::discovery)
