# A leaf engine (no report emitter, no splice) holds the empty relay twin, so its binary must carry no relay role,
# report emitter, splice or report-encode symbol.

if(NOT DEFINED BINARY)
    message(FATAL_ERROR "null_relay_symbol_guard: BINARY not set")
endif()

# MSVC-ABI linkers keep function and data symbols in the PDB, not in the image, so there the PDB is scanned instead;
# module streams hold the procedures, the globals stream the global data.
if(DEFINED PDB)
    if(NOT DEFINED PDBUTIL OR NOT EXISTS "${PDBUTIL}")
        message(FATAL_ERROR "null_relay_symbol_guard: no PDB scanner at '${PDBUTIL}', so the leaf binary's PDB cannot be scanned")
    endif()

    if(NOT EXISTS "${PDB}")
        message(FATAL_ERROR "null_relay_symbol_guard: no PDB at '${PDB}', so the symbols of ${BINARY} cannot be scanned")
    endif()

    execute_process(
        COMMAND ${PDBUTIL} dump --symbols --globals ${PDB}
        OUTPUT_VARIABLE PDB_OUT
        ERROR_VARIABLE PDB_ERR
        RESULT_VARIABLE PDB_RC)

    if(NOT PDB_RC EQUAL 0)
        message(FATAL_ERROR "null_relay_symbol_guard: the PDB scanner failed on ${PDB} (exit ${PDB_RC}): ${PDB_ERR}")
    endif()

    string(REGEX MATCHALL "[^\n]*(S_GPROC32|S_LPROC32|S_GDATA32|S_LDATA32|S_GTHREAD32|S_LTHREAD32)[^\n]*" NM_OUT "${PDB_OUT}")
    if(NOT NM_OUT MATCHES "S_GPROC32|S_LPROC32")
        message(FATAL_ERROR "null_relay_symbol_guard: the PDB scanner listed no symbols of ${PDB} (exit ${PDB_RC}): ${PDB_ERR}")
    endif()
else()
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
endif()

foreach(SYMBOL "detail::relay_" "io::peer_report_emitter" "io::forward_splice<" "encode_peer_report" "splice_pool")
    string(FIND "${NM_OUT}" "${SYMBOL}" FOUND_AT)
    if(NOT FOUND_AT EQUAL -1)
        message(FATAL_ERROR "null_relay_symbol_guard: the leaf binary contains a '${SYMBOL}' symbol — a leaf engine carries relay code.")
    endif()
endforeach()

message(STATUS "null_relay_symbol_guard: no relay symbol in the leaf binary — the relay role is structurally absent.")
