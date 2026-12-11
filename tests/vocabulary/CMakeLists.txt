if(NOT PLEXUS_BUILD_TESTS)
    return()
endif()

set(PLEXUS_TEST_PREFIX "vocabulary.")

# One probe source compiled at two language levels and linked into one binary, so a vocabulary type whose layout
# depends on the language level fails the test instead of corrupting memory across the boundary.
add_library(vocabulary_probe_cxx20 OBJECT vocabulary_probe.cpp)
set_target_properties(vocabulary_probe_cxx20 PROPERTIES CXX_STANDARD 20 CXX_STANDARD_REQUIRED ON)
target_compile_definitions(vocabulary_probe_cxx20 PRIVATE PLEXUS_VOCABULARY_PROBE_NS=cxx20)
target_link_libraries(vocabulary_probe_cxx20 PRIVATE plexus::core)

add_library(vocabulary_probe_cxx23 OBJECT vocabulary_probe.cpp)
set_target_properties(vocabulary_probe_cxx23 PROPERTIES CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON)
target_compile_definitions(vocabulary_probe_cxx23 PRIVATE PLEXUS_VOCABULARY_PROBE_NS=cxx23)
target_link_libraries(vocabulary_probe_cxx23 PRIVATE plexus::core)

plexus_add_catch_test(test_vocabulary_layout
    SOURCES test_vocabulary_layout.cpp
    LINKS vocabulary_probe_cxx20 vocabulary_probe_cxx23)

# A compile-only gate with no ctest entry: compat.h must stand as the first include of a C++23 translation unit, which
# a Catch2 test cannot show because its headers come first.
add_executable(vocabulary_include_order_probe include_order_probe.cpp)
set_target_properties(vocabulary_include_order_probe PROPERTIES CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON)
target_link_libraries(vocabulary_include_order_probe PRIVATE plexus::core)

# C++23, so the standard library can hand the in-house type a std::move_only_function; a library without one makes the
# source report its cases skipped.
plexus_add_catch_test(test_move_only_function_std_empty
    SOURCES test_move_only_function_std_empty.cpp
    LINKS plexus::core)
set_target_properties(test_move_only_function_std_empty PROPERTIES CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON)

# The crypto objects compile as C++20, so this C++23 consumer is the mixed case a downstream project builds. The crypto
# backend exists only where it is enabled.
if(TARGET plexus::crypto)
    plexus_add_catch_test(test_vocabulary_crypto_consumer
        SOURCES test_vocabulary_crypto_consumer.cpp $<TARGET_OBJECTS:plexus-crypto>
        LINKS plexus::crypto)
    set_target_properties(test_vocabulary_crypto_consumer PROPERTIES CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON)
endif()
