# The size gate's own rejections: an unregistered overage of a C++, CMakeLists.txt, CMake, CMake template, shell,
# Python or Lua file, a registered C++ or shell file grown past its ceiling, a second row for one path, and a
# path-shaped row under a non-file kind.
add_test(NAME size_gate.unregistered_overage_rejected
    COMMAND ${CMAKE_COMMAND} -DSIZE_GATE_SCAN=ON -DSIZE_GATE_FATAL=ON
            -DSIZE_GATE_ROOT=${CMAKE_CURRENT_SOURCE_DIR}
            -P ${PROJECT_SOURCE_DIR}/cmake/size_gate.cmake)
set_tests_properties(size_gate.unregistered_overage_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "over_limit_fixture\\.h: [0-9]+ lines over the 200 ceiling with no EXCEPTIONS\\.md row")

add_test(NAME size_gate.ceiling_growth_rejected
    COMMAND ${CMAKE_COMMAND} -DSIZE_GATE_SCAN=ON -DSIZE_GATE_FATAL=ON
            -DSIZE_GATE_ROOT=${CMAKE_CURRENT_SOURCE_DIR}/ceiling
            -P ${PROJECT_SOURCE_DIR}/cmake/size_gate.cmake)
set_tests_properties(size_gate.ceiling_growth_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "grown_fixture\\.h: 221 lines over its registered ceiling 220"
    FAIL_REGULAR_EXPRESSION "held_fixture\\.h")

add_test(NAME size_gate.duplicate_row_rejected
    COMMAND ${CMAKE_COMMAND} -DSIZE_GATE_SCAN=ON -DSIZE_GATE_FATAL=ON
            -DSIZE_GATE_ROOT=${CMAKE_CURRENT_SOURCE_DIR}/duplicate
            -P ${PROJECT_SOURCE_DIR}/cmake/size_gate.cmake)
set_tests_properties(size_gate.duplicate_row_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "duplicate_fixture\\.h: duplicate EXCEPTIONS\\.md row")

add_test(NAME size_gate.non_file_kind_rejected
    COMMAND ${CMAKE_COMMAND} -DSIZE_GATE_SCAN=ON -DSIZE_GATE_FATAL=ON
            -DSIZE_GATE_ROOT=${CMAKE_CURRENT_SOURCE_DIR}/kind
            -P ${PROJECT_SOURCE_DIR}/cmake/size_gate.cmake)
set_tests_properties(size_gate.non_file_kind_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "kind_fixture\\.h: EXCEPTIONS\\.md row kind 'function' is not file")

set(_script_kinds cmakelists cmake cmake_in shell python lua)
set(_script_fixtures CMakeLists\\.txt over_limit_fixture\\.cmake over_limit_fixture\\.cmake\\.in
    over_limit_fixture\\.sh over_limit_fixture\\.py over_limit_fixture\\.lua)
foreach(_kind _fixture IN ZIP_LISTS _script_kinds _script_fixtures)
    add_test(NAME size_gate.${_kind}_overage_rejected
        COMMAND ${CMAKE_COMMAND} -DSIZE_GATE_SCAN=ON -DSIZE_GATE_FATAL=ON
                -DSIZE_GATE_ROOT=${CMAKE_CURRENT_SOURCE_DIR}/scripts
                -P ${PROJECT_SOURCE_DIR}/cmake/size_gate.cmake)
    set_tests_properties(size_gate.${_kind}_overage_rejected PROPERTIES
        PASS_REGULAR_EXPRESSION "[ /]${_fixture}: [0-9]+ lines over the 200 ceiling with no EXCEPTIONS\\.md row")
endforeach()

add_test(NAME size_gate.script_ceiling_growth_rejected
    COMMAND ${CMAKE_COMMAND} -DSIZE_GATE_SCAN=ON -DSIZE_GATE_FATAL=ON
            -DSIZE_GATE_ROOT=${CMAKE_CURRENT_SOURCE_DIR}/script_ceiling
            -P ${PROJECT_SOURCE_DIR}/cmake/size_gate.cmake)
set_tests_properties(size_gate.script_ceiling_growth_rejected PROPERTIES
    PASS_REGULAR_EXPRESSION "grown_fixture\\.sh: 221 lines over its registered ceiling 220"
    FAIL_REGULAR_EXPRESSION "held_fixture\\.cmake|CMakeLists\\.txt")

# The tests/ tier runs on roots generated at configure time, so no committed fixture comes near its 400 lines.
function(_size_tier_case name)
    cmake_parse_arguments(PARSE_ARGV 1 _case "" "LINES;ROW;PASS;FAIL" "FILES")
    set(_root "${CMAKE_CURRENT_BINARY_DIR}/tier/${name}")
    file(REMOVE_RECURSE "${_root}")
    string(REPEAT "x\n" ${_case_LINES} _body)
    foreach(_file IN LISTS _case_FILES)
        file(WRITE "${_root}/tests/${_file}" "${_body}")
    endforeach()
    if(DEFINED _case_ROW)
        file(WRITE "${_root}/EXCEPTIONS.md" "| tests/${_case_FILES} | file | ${_case_ROW} | fixture |\n")
    endif()
    add_test(NAME size_gate.${name}
        COMMAND ${CMAKE_COMMAND} -DSIZE_GATE_SCAN=ON -DSIZE_GATE_FATAL=ON -DSIZE_GATE_ROOT=${_root}
                -P ${PROJECT_SOURCE_DIR}/cmake/size_gate.cmake)
    set_tests_properties(size_gate.${name} PROPERTIES PASS_REGULAR_EXPRESSION "${_case_PASS}")
    if(DEFINED _case_FAIL)
        set_tests_properties(size_gate.${name} PROPERTIES FAIL_REGULAR_EXPRESSION "${_case_FAIL}")
    endif()
endfunction()

_size_tier_case(tests_tier_overage_rejected LINES 401 FILES tier_fixture.cpp
    PASS "tests/tier_fixture\\.cpp: 401 lines over the 400 ceiling with no EXCEPTIONS\\.md row")
_size_tier_case(tests_tier_ceiling_accepted LINES 400 FILES tier_fixture.h
    PASS "size gate: clean \\(1 files scanned" FAIL "violation")
set(_script_overage "tests/tier_fixture\\.(sh|cmake): 201 lines over the 200 ceiling with no EXCEPTIONS\\.md row")
_size_tier_case(tests_script_limit_held LINES 201 FILES tier_fixture.sh tier_fixture.cmake
    PASS "${_script_overage}.*${_script_overage}")
set(_row_invalid "tests/tier_fixture\\.cc: EXCEPTIONS\\.md row has no valid ceiling above 400")
set(_row_stale "tests/tier_fixture\\.cc: has an EXCEPTIONS\\.md row but is only 350 lines \\(stale exception\\)")
_size_tier_case(tests_tier_stale_row_rejected LINES 350 ROW 350 FILES tier_fixture.cc
    PASS "${_row_invalid}.*${_row_stale}")

add_subdirectory(function)
add_subdirectory(function/macro)
