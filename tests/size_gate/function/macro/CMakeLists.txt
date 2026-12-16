# Functions a macro declares: two at one location keep their own lengths, and a body the macro holds is held to the
# ceiling by its reported length.
set(_macro_cases shared_location_lengths_kept macro_body_within_accepted macro_body_overage_rejected)
set(_macro_logs shared_location macro_body_within macro_body_over)
set(_macro_fixture "[^ ]*/macro/tests/macro_fixture\\.h")
set(_macro_verdicts
    "1 unsuppressed function overage\\(s\\):[^/]*- ${_macro_fixture}:17:1: warning: function 'fixture_case_17' exceeds [^\n]* -- 42 lines on screen"
    "function size gate: clean"
    "1 unsuppressed function overage\\(s\\):[^/]*- ${_macro_fixture}:60:1: warning: function 'fixture_registrar_60' exceeds [^\n]* -- 41 lines in its macro")
foreach(_case _log _verdict IN ZIP_LISTS _macro_cases _macro_logs _macro_verdicts)
    configure_file(${_log}_tidy.txt.in ${CMAKE_CURRENT_BINARY_DIR}/${_log}_tidy.txt @ONLY)
    add_test(NAME function_size_gate.${_case}
        COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON -DFUNC_GATE_ROOT=${CMAKE_CURRENT_SOURCE_DIR}
                -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_BINARY_DIR}/${_log}_tidy.txt
                -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
    set_tests_properties(function_size_gate.${_case} PROPERTIES PASS_REGULAR_EXPRESSION "${_verdict}")
endforeach()
set_tests_properties(function_size_gate.shared_location_lengths_kept PROPERTIES FAIL_REGULAR_EXPRESSION "fixture_registrar")

# A body a dependency's macro declares in a gated file is held even when the dependency's headers are system headers;
# the dependency's own functions stay out of view.
find_program(RUN_CLANG_TIDY NAMES run-clang-tidy run-clang-tidy.py)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND RUN_CLANG_TIDY)
    set(_live ${CMAKE_CURRENT_SOURCE_DIR}/live)
    set(_live_run ${CMAKE_CURRENT_BINARY_DIR}/live)
    set(_live_case ${_live}/tests/system_macro_case.cpp)
    file(WRITE ${_live_run}/compile_commands.json
        "[{\"directory\": \"${_live_run}\", \"command\": \"c++ -std=c++20 -isystem ${_live}/system -c ${_live_case}\", \"file\": \"${_live_case}\"}]\n")
    add_test(NAME function_size_gate.system_macro_body_rejected
        COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON -DFUNC_GATE_BUILD_DIR=${_live_run} -DFUNC_GATE_ROOT=${_live}
                -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
    set_tests_properties(function_size_gate.system_macro_body_rejected PROPERTIES
        PASS_REGULAR_EXPRESSION "1 unsuppressed function overage\\(s\\):[^/]*- [^ ]*/live/tests/system_macro_case\\.cpp:14:1: warning: function 'fixture_case_[0-9]+' exceeds [^\n]* -- 44 lines on screen"
        FAIL_REGULAR_EXPRESSION "fixture_dependency_long")
endif()
