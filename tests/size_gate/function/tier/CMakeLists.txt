# Under a source root, a function in tests/ is held to 40 lines on screen and one elsewhere still to 25.
set(_tier_cases tests_tier_overage_rejected tests_tier_ceiling_accepted library_ceiling_held)
set(_tier_logs tests_tier_overage tests_tier_ceiling library_ceiling)
set(_tier_verdicts
    "1 unsuppressed function overage\\(s\\):[^/]*- [^ ]*/tier/tests/tier_fixture\\.h:8:22: warning: function 'over_tests_tier' exceeds [^\n]* -- 41 lines on screen"
    "function size gate: clean"
    "1 unsuppressed function overage\\(s\\):[^/]*- [^ ]*/tier/backends/plexus-demo/tier_fixture\\.h:8:22: warning: function 'over_library_tier' exceeds [^\n]* -- 26 lines on screen")
foreach(_case _log _verdict IN ZIP_LISTS _tier_cases _tier_logs _tier_verdicts)
    configure_file(${_log}.txt.in ${CMAKE_CURRENT_BINARY_DIR}/${_log}.txt @ONLY)
    add_test(NAME function_size_gate.${_case}
        COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON -DFUNC_GATE_ROOT=${CMAKE_CURRENT_SOURCE_DIR}
                -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_BINARY_DIR}/${_log}.txt
                -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
    set_tests_properties(function_size_gate.${_case} PROPERTIES PASS_REGULAR_EXPRESSION "${_verdict}")
endforeach()
