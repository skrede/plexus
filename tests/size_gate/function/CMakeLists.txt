# The function gate's parsing of a recorded clang-tidy log: an unbalanced bracket in a quoted source line must
# neither fold warnings outside the gated directories into a library violation nor hide a real library overage.
add_test(NAME function_size_gate.bracket_noise_ignored
    COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
            -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_SOURCE_DIR}/bracket_noise.txt
            -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
set_tests_properties(function_size_gate.bracket_noise_ignored PROPERTIES
    PASS_REGULAR_EXPRESSION "function size gate: clean")

add_test(NAME function_size_gate.library_overage_rejected
    COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
            -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_SOURCE_DIR}/library_overage.txt
            -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
set_tests_properties(function_size_gate.library_overage_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "1 unsuppressed function overage\\(s\\):[^/]*- /src/backends/plexus-asio/include/plexus/asio/long_body\\.h:20:5: warning: function 'long_body' exceeds"
    FAIL_REGULAR_EXPRESSION "dummyFunction1")

# A tools/ overage fails the gate; a tools/ directory below an ungated one stays out of the scope anchored at the root.
add_test(NAME function_size_gate.tool_overage_rejected
    COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON -DFUNC_GATE_ROOT=/src
            -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_SOURCE_DIR}/tool_overage.txt
            -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
set_tests_properties(function_size_gate.tool_overage_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "1 unsuppressed function overage\\(s\\):[^/]*- /src/tools/demo_transcode/src/main\\.cpp:31:5: warning: function 'main' exceeds"
    FAIL_REGULAR_EXPRESSION "fixture_transcode")

# The function gate's compile-database coverage: a library source the database lacks is named, and a database
# holding every one passes.
add_test(NAME function_size_gate.coverage_missing_tu_rejected
    COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
            -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_SOURCE_DIR}/bracket_noise.txt
            -DFUNC_GATE_BUILD_DIR=${CMAKE_CURRENT_SOURCE_DIR}/database
            -DFUNC_GATE_SOURCES_FILE=${CMAKE_CURRENT_SOURCE_DIR}/database/sources_missing.txt
            -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
set_tests_properties(function_size_gate.coverage_missing_tu_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "function size gate: /src/backends/plexus-demo/src/c\\.cpp is compiled by a gated target but missing from the compile database"
    FAIL_REGULAR_EXPRESSION "src/(a|b)\\.cpp is compiled")

add_test(NAME function_size_gate.coverage_complete_accepted
    COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
            -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_SOURCE_DIR}/bracket_noise.txt
            -DFUNC_GATE_BUILD_DIR=${CMAKE_CURRENT_SOURCE_DIR}/database
            -DFUNC_GATE_SOURCES_FILE=${CMAKE_CURRENT_SOURCE_DIR}/database/sources_complete.txt
            -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
set_tests_properties(function_size_gate.coverage_complete_accepted PROPERTIES
    PASS_REGULAR_EXPRESSION "function size gate: clean")

# The function gate counts a function as it sits on screen: a template header puts a body that clang-tidy measures
# within the ceiling over it, and a function that fits is not named.
configure_file(screen/screen_tidy.txt.in ${CMAKE_CURRENT_BINARY_DIR}/screen_tidy.txt @ONLY)
add_test(NAME function_size_gate.screen_count_overage_rejected
    COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
            -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_BINARY_DIR}/screen_tidy.txt
            -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
set_tests_properties(function_size_gate.screen_count_overage_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "1 unsuppressed function overage\\(s\\):[^/]*- [^ ]*/screen_fixture\\.h:9:3: warning: function 'over_on_screen' exceeds [^\n]* -- 26 lines on screen"
    FAIL_REGULAR_EXPRESSION "within_on_screen")

# A constructor's member init list counts on screen though clang-tidy measures only its body; the second constructor
# fits at 25. A function laid out off the clang-format shape cannot be measured, and that fails the gate.
configure_file(screen/init_list_tidy.txt.in ${CMAKE_CURRENT_BINARY_DIR}/init_list_tidy.txt @ONLY)
add_test(NAME function_size_gate.init_list_overage_rejected
    COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
            -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_BINARY_DIR}/init_list_tidy.txt
            -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
set_tests_properties(function_size_gate.init_list_overage_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "1 unsuppressed function overage\\(s\\):[^/]*- [^ ]*/init_list_fixture\\.h:11:14: warning: function 'init_list_fixture' exceeds [^\n]* -- 26 lines on screen"
    FAIL_REGULAR_EXPRESSION "init_list_fixture\\.h:38:")

configure_file(screen/unmeasurable_tidy.txt.in ${CMAKE_CURRENT_BINARY_DIR}/unmeasurable_tidy.txt @ONLY)
add_test(NAME function_size_gate.unmeasurable_rejected
    COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
            -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_BINARY_DIR}/unmeasurable_tidy.txt
            -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
set_tests_properties(function_size_gate.unmeasurable_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "1 unsuppressed function overage\\(s\\):[^/]*- [^ ]*/unmeasurable_fixture\\.h:9:22: warning: function 'brace_on_signature_line' exceeds [^\n]* -- not measurable from the source")

# A wrapped template head belongs to the signature: an out-of-class definition counts from its 'template<' line.
configure_file(screen/wrapped_head_tidy.txt.in ${CMAKE_CURRENT_BINARY_DIR}/wrapped_head_tidy.txt @ONLY)
add_test(NAME function_size_gate.wrapped_template_head_measured
    COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
            -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_BINARY_DIR}/wrapped_head_tidy.txt -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
set_tests_properties(function_size_gate.wrapped_template_head_measured PROPERTIES
    PASS_REGULAR_EXPRESSION "1 unsuppressed function overage\\(s\\):[^/]*- [^ ]*/wrapped_head_fixture\\.h:21:146: warning: function 'over_on_screen' exceeds [^\n]* -- 26 lines on screen"
    FAIL_REGULAR_EXPRESSION "within_on_screen")

# An overage passes only through the EXCEPTIONS.md function row naming its file and function, up to the row's ceiling.
# A row whose function outgrew it, fits, is absent from its file, or is listed twice fails, and so does a row whose name
# two functions of its file over the ceiling share: it covers neither.
configure_file(screen/exception_tidy.txt.in ${CMAKE_CURRENT_BINARY_DIR}/exception_tidy.txt @ONLY)
set(_row_cases registered_accepted grown_rejected stale_rejected unmatched_rejected file_rejected duplicate_rejected ambiguous_rejected)
set(_row_logs screen exception screen screen screen screen exception)
set(_row_overage "exceeds [^\n]* -- 26 lines on screen")
set(_row_verdicts "function size gate: clean"
    "backends/plexus-demo/exception_fixture\\.h `grown_on_screen`: 27 lines on screen over its registered ceiling 26"
    "stale function exception: backends/plexus-demo/screen_fixture\\.h `within_on_screen` \\(measured at 25 or fewer lines on screen\\)"
    "stale function exception: backends/plexus-demo/screen_fixture\\.h `absent_on_screen` \\(not measured\\)"
    "screen_fixture\\.h:9:3: warning: function 'over_on_screen' ${_row_overage}.*stale function exception: backends/plexus-demo/exception_fixture\\.h `over_on_screen` \\(not measured\\)"
    "backends/plexus-demo/screen_fixture\\.h `over_on_screen`: duplicate function row"
    "exception_fixture\\.h:35:3: warning: function 'overloaded_on_screen' ${_row_overage}.*exception_fixture\\.h:62:3: warning: function 'overloaded_on_screen' ${_row_overage}.*backends/plexus-demo/exception_fixture\\.h `overloaded_on_screen`: 2 functions of this name over the ceiling")
foreach(_case _log _verdict IN ZIP_LISTS _row_cases _row_logs _row_verdicts)
    string(REGEX REPLACE "_(accepted|rejected)$" "" _row_dir ${_case})
    add_test(NAME function_size_gate.exception_${_case}
        COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
                -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_BINARY_DIR}/${_log}_tidy.txt -DFUNC_GATE_ROOT=${CMAKE_CURRENT_SOURCE_DIR}/screen
                -DFUNC_GATE_EXCEPTIONS=${CMAKE_CURRENT_SOURCE_DIR}/exceptions/${_row_dir}/EXCEPTIONS.md
                -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
    set_tests_properties(function_size_gate.exception_${_case} PROPERTIES PASS_REGULAR_EXPRESSION "${_verdict}")
endforeach()
set_tests_properties(function_size_gate.exception_duplicate_rejected PROPERTIES FAIL_REGULAR_EXPRESSION "unsuppressed")

# The run check over a recorded run that exits nonzero with clang-tidy's per-TU lines in its error output, where an
# older run-clang-tidy writes them: those lines pass and are never echoed, while a library source left unprocessed,
# a clang-tidy that died, or any other error output fails the gate.
configure_file(stderr/measured_tidy.txt.in ${CMAKE_CURRENT_BINARY_DIR}/measured_tidy.txt @ONLY)
set(_stderr_cases noise_accepted library_error_rejected signal_rejected residue_rejected)
set(_stderr_fixtures noise library_error signal residue)
set(_stderr_verdicts "clean"
    "clang-tidy did not finish a source:[^/]*Error while processing /src/backends/plexus-demo/src/broken\\.cpp"
    "clang-tidy did not finish a source:[^/]*/src/tests/node/crash\\.cpp: terminated by signal 11"
    "run-clang-tidy failed \\(exit 1\\):[^/]*Unable to run clang-tidy\\.")
foreach(_case _fixture _verdict IN ZIP_LISTS _stderr_cases _stderr_fixtures _stderr_verdicts)
    add_test(NAME function_size_gate.stderr_${_case}
        COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
                -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_BINARY_DIR}/measured_tidy.txt -DFUNC_GATE_TIDY_RC=1
                -DFUNC_GATE_TIDY_ERR=${CMAKE_CURRENT_SOURCE_DIR}/stderr/${_fixture}.txt
                -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
    set_tests_properties(function_size_gate.stderr_${_case} PROPERTIES
        PASS_REGULAR_EXPRESSION "function size gate: ${_verdict}" FAIL_REGULAR_EXPRESSION "warnings generated")
endforeach()

add_subdirectory(tier)

# A source declared an expected compile failure is excused by its exact path: with both failing sources declared the
# run is clean, and a source of the same name in another directory is not excused by the other's declaration.
set(_compile_fail_dir ${CMAKE_CURRENT_BINARY_DIR}/compile_fail)
file(WRITE ${_compile_fail_dir}/both.txt
    "/src/backends/plexus-demo/src/declared_fail.cpp\n/src/backends/plexus-demo/declared_fail.cpp\n")
file(WRITE ${_compile_fail_dir}/one.txt "/src/backends/plexus-demo/src/declared_fail.cpp\n")
set(_compile_fail_cases expected_compile_failure_ignored unexpected_compile_failure_rejected)
set(_compile_fail_lists both one)
set(_compile_fail_verdicts "clean"
    "clang-tidy did not finish a source:[^/]*Error while processing /src/backends/plexus-demo/declared_fail\\.cpp\\.")
foreach(_case _list _verdict IN ZIP_LISTS _compile_fail_cases _compile_fail_lists _compile_fail_verdicts)
    add_test(NAME function_size_gate.${_case}
        COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON
                -DFUNC_GATE_TIDY_LOG=${CMAKE_CURRENT_BINARY_DIR}/measured_tidy.txt -DFUNC_GATE_TIDY_RC=1
                -DFUNC_GATE_TIDY_ERR=${CMAKE_CURRENT_SOURCE_DIR}/compile_fail.txt
                -DFUNC_GATE_EXPECTED_FAILURES=${_compile_fail_dir}/${_list}.txt
                -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
    set_tests_properties(function_size_gate.${_case} PROPERTIES
        PASS_REGULAR_EXPRESSION "function size gate: ${_verdict}" FAIL_REGULAR_EXPRESSION "plexus-demo/src/declared_fail")
endforeach()

# The function gate fails closed on a clang-tidy run that measured nothing: run-clang-tidy without a database, a
# database without a source, and a library source clang-tidy cannot open. Each runs the real tool, so each needs it.
find_program(RUN_CLANG_TIDY NAMES run-clang-tidy run-clang-tidy.py)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND RUN_CLANG_TIDY)
    set(_run_dir ${CMAKE_CURRENT_BINARY_DIR}/run)
    file(MAKE_DIRECTORY ${_run_dir}/no_database)
    file(WRITE ${_run_dir}/empty_database/compile_commands.json "[]\n")
    set(_missing ${_run_dir}/missing_source/backends/plexus-demo/src/missing.cpp)
    file(WRITE ${_run_dir}/missing_source/compile_commands.json
        "[{\"directory\": \"${_run_dir}/missing_source\", \"command\": \"c++ -std=c++20 -c ${_missing}\", \"file\": \"${_missing}\"}]\n")
    set(_run_cases no_database empty_database missing_source)
    set(_run_verdicts "run-clang-tidy failed \\(exit [0-9]+\\)" "clang-tidy measured no function"
        "clang-tidy did not finish a source:[^/]*Error while processing [^ ]*/missing_source/backends/plexus-demo/src/missing\\.cpp")
    foreach(_case _verdict IN ZIP_LISTS _run_cases _run_verdicts)
        add_test(NAME function_size_gate.${_case}_run_rejected
            COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON -DFUNC_GATE_BUILD_DIR=${_run_dir}/${_case}
                    -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
        set_tests_properties(function_size_gate.${_case}_run_rejected PROPERTIES PASS_REGULAR_EXPRESSION "function size gate: ${_verdict}")
    endforeach()

    # A source whose clang-tidy dies is rerun once, and the rerun decides: the source is clean, it holds an overage, or
    # its clang-tidy dies again. The wrapper dies on a crash_ source once per stamp, or every time; a run starts unstamped.
    set(_crash_dir ${CMAKE_CURRENT_BINARY_DIR}/crash)
    set(_reran "function size gate: reran 1 source\\(s\\) clang-tidy crashed on:[^\n]*\n *[^ ]*/")
    set(_crash_cases crash_once_clean_accepted crash_once_overage_rejected crash_twice_rejected)
    set(_crash_sources clean overage twice)
    set(_crash_modes once once always)
    set(_crash_verdicts "${_reran}crash_clean\\.cpp.*function size gate: clean"
        "${_reran}crash_overage\\.cpp.*function size gate: 1 unsuppressed function overage\\(s\\):[^/]*- [^ ]*/crash_overage\\.cpp:5:15: warning: function 'crash_overage' exceeds [^\n]* -- 26 lines on screen"
        "function size gate: clang-tidy did not finish a source:[^/]*[^ ]*/crash_twice\\.cpp: terminated by signal [0-9]+")
    add_test(NAME function_size_gate.crash_stamps_cleared
        COMMAND ${CMAKE_COMMAND} -E rm -f ${_crash_dir}/clean.stamp ${_crash_dir}/overage.stamp ${_crash_dir}/twice.stamp)
    set_tests_properties(function_size_gate.crash_stamps_cleared PROPERTIES FIXTURES_SETUP function_size_gate_crash)
    foreach(_case _source _mode _verdict IN ZIP_LISTS _crash_cases _crash_sources _crash_modes _crash_verdicts)
        set(_file ${CMAKE_CURRENT_SOURCE_DIR}/crash/backends/plexus-demo/src/crash_${_source}.cpp)
        file(WRITE ${_crash_dir}/${_source}/compile_commands.json
            "[{\"directory\": \"${_crash_dir}/${_source}\", \"command\": \"c++ -std=c++20 -c ${_file}\", \"file\": \"${_file}\"}]\n")
        add_test(NAME function_size_gate.${_case}
            COMMAND ${CMAKE_COMMAND} -DFUNC_GATE_SCAN=ON -DFUNC_GATE_FATAL=ON -DFUNC_GATE_BUILD_DIR=${_crash_dir}/${_source}
                    -DFUNC_GATE_TIDY_BINARY=${CMAKE_CURRENT_SOURCE_DIR}/crash/crash_tidy.sh
                    -P ${PROJECT_SOURCE_DIR}/cmake/function_size_gate.cmake)
        set_tests_properties(function_size_gate.${_case} PROPERTIES
            PASS_REGULAR_EXPRESSION "${_verdict}" FIXTURES_REQUIRED function_size_gate_crash
            ENVIRONMENT "CRASH_TIDY_REAL=clang-tidy;CRASH_TIDY_MODE=${_mode};CRASH_TIDY_STAMP=${_crash_dir}/${_source}.stamp")
    endforeach()
endif()
