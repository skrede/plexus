set(PLEXUS_TEST_PREFIX "oracle.")

plexus_add_catch_test(test_transcript_oracle
    SOURCES test_transcript_oracle.cpp
    LINKS plexus::plexus plexus::inproc plexus::discovery plexus::testing)

plexus_add_catch_test(test_destruction_matrix
    SOURCES test_destruction_matrix.cpp
    LINKS plexus::plexus plexus::inproc plexus::discovery plexus::testing)
