#include "test_seal_failure_common.h"

#include <openssl/crypto.h>

#include <catch2/catch_session.hpp>

#include <cstdio>
#include <string>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <string_view>

namespace {

bool refusing = false;
std::string refused_site;
std::int32_t refusals = 0;

bool refuse(const char *file)
{
    if(!refusing || !std::string_view{file ? file : ""}.ends_with(refused_site))
        return false;
    ++refusals;
    return true;
}

void *refusing_malloc(std::size_t size, const char *file, int)
{
    return refuse(file) ? nullptr : std::malloc(size);
}

void *refusing_realloc(void *block, std::size_t size, const char *file, int)
{
    return refuse(file) ? nullptr : std::realloc(block, size);
}

void forwarding_free(void *block, const char *, int)
{
    std::free(block);
}

}

namespace seal_failure_fixture {

refused_allocations_scope::refused_allocations_scope()
        : refused_allocations_scope(std::string_view{})
{
}

refused_allocations_scope::refused_allocations_scope(std::string_view site)
{
    refused_site = site;
    refusing     = true;
}

refused_allocations_scope::~refused_allocations_scope()
{
    refusing = false;
    refused_site.clear();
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
