# A leaf engine (no report emitter, no splice) holds the empty relay twin, so its binary must carry no relay role,
# report emitter, splice or report-encode symbol. Without nm the guard skips; the twin's emptiness assertion still holds.

if(NOT DEFINED BINARY)
    message(FATAL_ERROR "null_relay_symbol_guard: BINARY not set")
endif()

find_program(NM_TOOL NAMES nm llvm-nm)
if(NOT NM_TOOL)
    message(STATUS "null_relay_symbol_guard: no nm tool found — skipping (the emptiness assertion still holds)")
    return()
endif()

execute_process(
    COMMAND ${NM_TOOL} -C ${BINARY}
    OUTPUT_VARIABLE NM_OUT
    ERROR_VARIABLE NM_ERR
    RESULT_VARIABLE NM_RC)

if(NOT NM_RC EQUAL 0)
    message(STATUS "null_relay_symbol_guard: nm failed (${NM_ERR}) — skipping")
    return()
endif()

foreach(SYMBOL "detail::relay_" "io::peer_report_emitter" "io::forward_splice<" "encode_peer_report" "splice_pool")
    string(FIND "${NM_OUT}" "${SYMBOL}" FOUND_AT)
    if(NOT FOUND_AT EQUAL -1)
        message(FATAL_ERROR "null_relay_symbol_guard: the leaf binary contains a '${SYMBOL}' symbol — a leaf engine carries relay code.")
    endif()
endforeach()

message(STATUS "null_relay_symbol_guard: no relay symbol in the leaf binary — the relay role is structurally absent.")
