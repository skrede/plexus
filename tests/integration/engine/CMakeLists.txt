# The alloc gate snapshots the single-TU global operator-new counter across a steady-state loop and asserts a zero
# delta; concurrent test processes perturb that window, so it runs alone.
plexus_add_catch_test(test_hot_path_alloc
    SOURCES test_hot_path_alloc.cpp
    LINKS plexus::core plexus::wire plexus::inproc
    PROPERTIES RUN_SERIAL TRUE)

# An alloc gate over the single-TU operator-new counter; concurrent test processes perturb it, so it runs alone.
plexus_add_catch_test(test_typed_inproc_alloc
    SOURCES test_typed_inproc_alloc.cpp
    LINKS plexus::plexus plexus::inproc plexus::discovery
    PROPERTIES RUN_SERIAL TRUE)

plexus_add_catch_test(test_reqres_roundtrip_inproc
    SOURCES test_reqres_roundtrip_inproc.cpp test_reqres_roundtrip_inproc_noalloc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_peer_session_same_host_inproc
    SOURCES test_peer_session_same_host_inproc.cpp
    LINKS plexus::core plexus::shm plexus::wire plexus::inproc)

# An alloc gate over the single-TU operator-new counter; concurrent test processes perturb it, so it runs alone.
plexus_add_catch_test(test_reconnect_inproc
    SOURCES test_reconnect_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc
    PROPERTIES RUN_SERIAL TRUE)

plexus_add_catch_test(test_reconnect_observer_inproc
    SOURCES test_reconnect_observer_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_routing_engine_inproc
    SOURCES test_routing_engine_inproc.cpp test_routing_engine_inproc_isolation.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_engine_close_holds_transport
    SOURCES test_engine_close_holds_transport.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_dial_cancel_inproc
    SOURCES test_dial_cancel_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_dial_attribution_inproc
    SOURCES test_dial_attribution_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_redial_reentry_inproc
    SOURCES test_redial_reentry_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_shared_receive_route
    SOURCES test_shared_receive_route.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_object_route_inproc
    SOURCES test_object_route_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_drop_seam_inproc
    SOURCES test_drop_seam_inproc.cpp
    LINKS plexus::core plexus::shm plexus::wire plexus::inproc)

plexus_add_catch_test(test_protocol_close_redial_inproc
    SOURCES test_protocol_close_redial_inproc.cpp test_protocol_close_reentry_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_multipeer_reconnect_inproc
    SOURCES test_multipeer_reconnect_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_peer_observer_inproc
    SOURCES test_peer_observer_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_graph_change_reentrancy_inproc
    SOURCES test_graph_change_reentrancy_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

# An alloc gate over the single-TU operator-new counter; concurrent test processes perturb it, so it runs alone.
plexus_add_catch_test(test_graph_change_alloc
    SOURCES test_graph_change_alloc.cpp
    LINKS plexus::core plexus::wire plexus::inproc
    PROPERTIES RUN_SERIAL TRUE)

plexus_add_catch_test(test_obs_tap_points
    SOURCES test_obs_tap_points.cpp test_obs_tap_points_rpc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_spine_lifecycle_inproc
    SOURCES test_spine_lifecycle_inproc.cpp test_spine_lifecycle_inproc_edges.cpp
    LINKS plexus::plexus plexus::wire plexus::inproc plexus::discovery)

plexus_add_catch_test(test_unsubscribe_e2e_inproc
    SOURCES test_unsubscribe_e2e_inproc.cpp
    LINKS plexus::plexus plexus::wire plexus::inproc plexus::discovery)

plexus_add_catch_test(test_dispatch_hint_retention_inproc
    SOURCES test_dispatch_hint_retention_inproc.cpp
    LINKS plexus::plexus plexus::wire plexus::inproc plexus::discovery)

plexus_add_catch_test(test_unsolicited_data_inproc
    SOURCES test_unsolicited_data_inproc.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

if(PLEXUS_ENABLE_ASIO_BACKEND)
    target_link_libraries(test_hot_path_alloc PRIVATE plexus::asio)
    target_compile_definitions(test_hot_path_alloc PRIVATE PLEXUS_HAVE_ASIO_MUX)

    if(PLEXUS_ENABLE_CRYPTO_BACKEND)
        target_sources(test_hot_path_alloc PRIVATE $<TARGET_OBJECTS:plexus-crypto>)
        target_link_libraries(test_hot_path_alloc PRIVATE plexus::crypto)
        target_compile_definitions(test_hot_path_alloc PRIVATE PLEXUS_HAVE_CRYPTO_DATAGRAM)
    endif()
endif()

plexus_add_catch_test(test_forwarded_dedup_delivery
    SOURCES test_forwarded_dedup_delivery.cpp
    LINKS plexus::core plexus::wire plexus::inproc)

plexus_add_catch_test(test_null_relay_role
    SOURCES test_null_relay_role.cpp
    LINKS plexus::core plexus::wire plexus::inproc plexus::testing)

# A leaf engine holds the empty relay twin: the leaf-only binary carries no relay role, report emitter, splice or
# report-encode symbol. The scan reads nm output, or the PDB where an MSVC-ABI linker keeps the symbols there; it is
# registered only where the toolchain provides nm.
if(CMAKE_NM)
    if(MSVC)
        cmake_path(GET CMAKE_NM PARENT_PATH nm_dir)
        cmake_path(GET CMAKE_CXX_COMPILER PARENT_PATH cxx_dir)
        find_program(PLEXUS_LLVM_PDBUTIL NAMES llvm-pdbutil HINTS ${nm_dir} ${cxx_dir})
        set(symbol_source -DPDB=$<TARGET_PDB_FILE:test_null_relay_role> -DPDBUTIL=${PLEXUS_LLVM_PDBUTIL})
    else()
        set(symbol_source -DNM=${CMAKE_NM})
    endif()
    add_test(NAME integration.null_relay_no_relay_symbol
        COMMAND ${CMAKE_COMMAND}
            -DBINARY=$<TARGET_FILE:test_null_relay_role>
            ${symbol_source}
            -P ${CMAKE_CURRENT_SOURCE_DIR}/null_relay_symbol_guard.cmake)
endif()
