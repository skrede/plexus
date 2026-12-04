#ifndef HPP_GUARD_TESTS_CRYPTO_TEST_SEAL_FAILURE_COMMON_H
#define HPP_GUARD_TESTS_CRYPTO_TEST_SEAL_FAILURE_COMMON_H

#include <cstdint>

namespace seal_failure_fixture {

// Every OpenSSL allocation fails while one is alive, through the hooks the executable's main installs.
class refused_allocations_scope
{
public:
    refused_allocations_scope();

    ~refused_allocations_scope();
};

std::int32_t refused_allocations();

}

#endif
