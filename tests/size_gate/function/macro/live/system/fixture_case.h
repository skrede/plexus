#ifndef HPP_GUARD_TESTS_SIZE_GATE_FUNCTION_MACRO_LIVE_SYSTEM_FIXTURE_CASE_H
#define HPP_GUARD_TESTS_SIZE_GATE_FUNCTION_MACRO_LIVE_SYSTEM_FIXTURE_CASE_H

#include <cstdint>

#define FIXTURE_CASE_PASTE(prefix, counter) prefix##counter
#define FIXTURE_CASE_NAME(prefix, counter) FIXTURE_CASE_PASTE(prefix, counter)
#define FIXTURE_CASE() inline void FIXTURE_CASE_NAME(fixture_case_, __COUNTER__)(std::uint32_t &value)

inline std::uint32_t fixture_dependency_long(std::uint32_t value)
{
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    value += 1;
    return value;
}

#endif
