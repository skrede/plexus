#ifndef HPP_GUARD_TESTS_SIZE_GATE_FUNCTION_MACRO_TESTS_MACRO_FIXTURE_H
#define HPP_GUARD_TESTS_SIZE_GATE_FUNCTION_MACRO_TESTS_MACRO_FIXTURE_H

#include <cstdint>

#define MACRO_FIXTURE_PASTE(prefix, line) prefix##line
#define MACRO_FIXTURE_NAME(prefix, line) MACRO_FIXTURE_PASTE(prefix, line)
#define MACRO_FIXTURE_CASE()                                                                                                                                                            \
    inline std::uint32_t MACRO_FIXTURE_NAME(fixture_registrar_, __LINE__)()                                                                                                             \
    {                                                                                                                                                                                   \
        return 0;                                                                                                                                                                       \
    }                                                                                                                                                                                   \
    inline void MACRO_FIXTURE_NAME(fixture_case_, __LINE__)(std::uint32_t &value)

namespace plexus::demo {

MACRO_FIXTURE_CASE()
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
}

MACRO_FIXTURE_CASE()
{
    value += 1;
}

}

#endif
