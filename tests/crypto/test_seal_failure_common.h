#ifndef HPP_GUARD_TESTS_CRYPTO_TEST_SEAL_FAILURE_COMMON_H
#define HPP_GUARD_TESTS_CRYPTO_TEST_SEAL_FAILURE_COMMON_H

#include <cstdint>
#include <string_view>

namespace seal_failure_fixture {

// OpenSSL allocations fail while one is alive, through the hooks main installs: every one, or only those OpenSSL makes
// from a source file whose path ends in site.
class refused_allocations_scope
{
public:
    refused_allocations_scope();

    explicit refused_allocations_scope(std::string_view site);

    ~refused_allocations_scope();
};

std::int32_t refused_allocations();

}

#endif
