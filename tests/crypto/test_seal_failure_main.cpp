#include "test_seal_failure_common.h"

#include <openssl/crypto.h>

#include <catch2/catch_session.hpp>

#include <cstdio>
#include <cstddef>
#include <cstdint>
#include <cstdlib>

namespace {

bool refusing         = false;
std::int32_t refusals = 0;

void *refusing_malloc(std::size_t size, const char *, int)
{
    if(!refusing)
        return std::malloc(size);
    ++refusals;
    return nullptr;
}

void *refusing_realloc(void *block, std::size_t size, const char *, int)
{
    if(!refusing)
        return std::realloc(block, size);
    ++refusals;
    return nullptr;
}

void forwarding_free(void *block, const char *, int)
{
    std::free(block);
}

}

namespace seal_failure_fixture {

refused_allocations_scope::refused_allocations_scope()
{
    refusing = true;
}

refused_allocations_scope::~refused_allocations_scope()
{
    refusing = false;
}

std::int32_t refused_allocations()
{
    return refusals;
}

}

// OpenSSL takes allocator hooks only before its first allocation, so main installs them before any case runs.
int main(int argc, char **argv)
{
    if(CRYPTO_set_mem_functions(refusing_malloc, refusing_realloc, forwarding_free) != 1)
    {
        std::fputs("OpenSSL refused the allocator hooks: it allocated before main\n", stderr);
        return 1;
    }
    return Catch::Session().run(argc, argv);
}
