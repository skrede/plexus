#ifndef HPP_GUARD_TESTS_SHM_HARNESS_CHILD_ARGS_H
#define HPP_GUARD_TESTS_SHM_HARNESS_CHILD_ARGS_H

#include "topology_block.h"

#include <string>
#include <vector>
#include <cstdint>
#include <charconv>
#include <optional>
#include <string_view>
#include <system_error>

namespace shm_harness {

inline constexpr std::uint32_t k_node_arg_count = 9;

struct node_args
{
    std::string block;
    std::uint32_t index;
    std::uint32_t count;
    std::string fqn;
    std::string role;
    bool hint;
    bool deny;
    bool crossed;
    std::string composition;
};

struct registry_args
{
    std::string block;
    std::uint32_t index;
    std::string fqn;
    std::string role;
};

inline std::optional<std::uint32_t> to_u32(std::string_view text)
{
    std::uint32_t value     = 0;
    const char *const end   = text.data() + text.size();
    const auto [last, errc] = std::from_chars(text.data(), end, value);
    if(errc != std::errc{} || last != end)
        return std::nullopt;
    return value;
}

inline std::optional<node_args> parse_node_args(const std::vector<std::string> &argv)
{
    const bool sized                         = argv.size() == k_node_arg_count;
    const std::optional<std::uint32_t> index = sized ? to_u32(argv[1]) : std::nullopt;
    const std::optional<std::uint32_t> count = sized ? to_u32(argv[2]) : std::nullopt;
    if(!index || !count || *count > k_max_nodes || *index >= *count)
        return std::nullopt;
    return node_args{argv[0], *index, *count, argv[3], argv[4], argv[5] == "1", argv[6] == "1", argv[7] == "1", argv[8]};
}

inline std::optional<registry_args> parse_registry_args(const std::vector<std::string> &argv)
{
    const std::optional<std::uint32_t> index = argv.size() == 4 ? to_u32(argv[1]) : std::nullopt;
    if(!index || *index >= k_max_nodes)
        return std::nullopt;
    return registry_args{argv[0], *index, argv[2], argv[3]};
}

}

#endif
