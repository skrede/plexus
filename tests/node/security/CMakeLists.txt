plexus_add_catch_test(test_node_security_plumbing
    SOURCES test_node_security_plumbing.cpp
    LINKS plexus::plexus plexus::inproc plexus::discovery)

plexus_add_catch_test(test_node_security_refusals
    SOURCES test_node_security_refusals.cpp
    LINKS plexus::plexus plexus::inproc plexus::discovery)
