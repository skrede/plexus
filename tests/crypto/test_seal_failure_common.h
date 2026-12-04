#ifndef HPP_GUARD_TESTS_CRYPTO_TEST_SEAL_FAILURE_COMMON_H
#define HPP_GUARD_TESTS_CRYPTO_TEST_SEAL_FAILURE_COMMON_H

#include <cstdint>

namespace seal_failure_fixture {

// OpenSSL allocations fail while one is alive, every one or only the next count, through the hooks main installs.
class refused_allocations_scope
{
public:
    refused_allocations_scope();

    explicit refused_allocations_scope(std::int32_t count);

    ~refused_allocations_scope();
};

std::int32_t refused_allocations();

}

#endif
