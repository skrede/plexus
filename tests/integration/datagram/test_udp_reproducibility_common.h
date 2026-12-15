#ifndef HPP_GUARD_TESTS_INTEGRATION_DATAGRAM_TEST_UDP_REPRODUCIBILITY_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_DATAGRAM_TEST_UDP_REPRODUCIBILITY_COMMON_H

// The cross-class UDP reproducibility test: BOTH UDP delivery classes proven over 100
// in-body iterations each, with the ctest invocation re-run across >=3 process runs (a
// transport/timing claim is NEVER made from a single run). The two classes:
//   * best_effort: a fire-and-forget "udp" flow delivers the published frame on a clean
//     loopback path (no loss injected — best_effort makes no delivery guarantee, so the
//     reproducible claim is "the clean path delivers every iteration").
//   * reliable-ARQ over loss: a "udpr" reliable-datagram flow over a deterministically
//     lossy relay delivers EVERY frame IN ORDER every iteration (the guarantee holds
//     under loss, reproducibly).
// This is the live cross-class proof; the numeric-default sweep
// (test_udp_arq_sweep) substantiates the constants the reliable class rests on.

#include "udp_loopback_common.h"

#include "plexus/asio/udp_server.h"
#include "plexus/asio/udp_channel.h"
#include "plexus/asio/udp_transport.h"

#include "plexus/testing/pump.h"

#include <catch2/catch_test_macros.hpp>

#include <asio/io_context.hpp>

#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace pasio = plexus::asio;
namespace pio   = plexus::io;

namespace udp_repro_fixture {

using ms = std::chrono::milliseconds;

constexpr pasio::udp_transport::arq_type::schedule fast_hs{ms{20}, ms{40}, ms{80}};

inline plexus::datagram::detail::udp_arq_options fast_arq()
{
    return plexus::datagram::detail::udp_arq_options{.window = 64, .initial_rto = ms{20}, .min_rto = ms{10}, .max_rto = ms{80}, .max_retransmit = 12};
}

inline std::vector<std::byte> bytes_of(const std::string &s)
{
    std::vector<std::byte> out(s.size());
    for(std::size_t i = 0; i < s.size(); ++i)
        out[i] = static_cast<std::byte>(s[i]);
    return out;
}

inline std::string str_of(std::span<const std::byte> b)
{
    std::string s(b.size(), '\0');
    for(std::size_t i = 0; i < b.size(); ++i)
        s[i] = static_cast<char>(std::to_integer<unsigned char>(b[i]));
    return s;
}

using udp_loopback::action;
using udp_loopback::relay;

}

#endif
