# A leaf engine (no report emitter, no splice) holds the empty relay twin, so its binary must carry no relay role,
# report emitter, splice or report-encode symbol.

if(NOT DEFINED BINARY)
    message(FATAL_ERROR "null_relay_symbol_guard: BINARY not set")
endif()

if(NOT DEFINED NM OR NOT EXISTS "${NM}")
    message(FATAL_ERROR "null_relay_symbol_guard: no nm tool at '${NM}', so the leaf binary cannot be scanned")
endif()

execute_process(
    COMMAND ${NM} -C ${BINARY}
    OUTPUT_VARIABLE NM_OUT
    ERROR_VARIABLE NM_ERR
    RESULT_VARIABLE NM_RC)

if(NOT NM_RC EQUAL 0 OR NM_OUT STREQUAL "")
    message(FATAL_ERROR "null_relay_symbol_guard: nm listed no symbols of ${BINARY} (exit ${NM_RC}): ${NM_ERR}")
endif()

foreach(SYMBOL "detail::relay_" "io::peer_report_emitter" "io::forward_splice<" "encode_peer_report" "splice_pool")
    string(FIND "${NM_OUT}" "${SYMBOL}" FOUND_AT)
    if(NOT FOUND_AT EQUAL -1)
        message(FATAL_ERROR "null_relay_symbol_guard: the leaf binary contains a '${SYMBOL}' symbol — a leaf engine carries relay code.")
    endif()
endforeach()

message(STATUS "null_relay_symbol_guard: no relay symbol in the leaf binary — the relay role is structurally absent.")
