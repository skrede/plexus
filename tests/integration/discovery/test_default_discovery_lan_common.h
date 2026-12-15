#ifndef HPP_GUARD_TESTS_INTEGRATION_DISCOVERY_TEST_DEFAULT_DISCOVERY_LAN_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_DISCOVERY_TEST_DEFAULT_DISCOVERY_LAN_COMMON_H

#include "plexus/asio/asio_policy.h"
#include "plexus/asio/asio_transport.h"
#include "plexus/asio/default_discovery.h"

#include "plexus/node.h"
#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/discovery/discovery_health.h"
#include "plexus/discovery/discovery_options.h"

#include "plexus/testing/pump.h"
#include "plexus/testing/inspect.h"

#include <asio/io_context.hpp>

#include <chrono>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <algorithm>

namespace pasio = plexus::asio;
using asio_node = plexus::basic_node<pasio::asio_policy, pasio::asio_transport>;
using plexus::discovery::discovery_health;

namespace default_discovery_lan_fixture {

inline plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0]  = std::byte{seed};
    id[15] = std::byte{static_cast<unsigned char>(seed ^ 0x5a)};
    return id;
}

// Awareness here is lazy (dial_eagerly defaults false), so a noted peer is recorded in known()
// without a dial and the seed is inert for this awareness proof.
inline plexus::node_options make_opts()
{
    plexus::node_options opts;
    opts.redial_seed = 0xC0FFEEu;
    return opts;
}

inline std::int64_t median_ms(std::vector<std::int64_t> xs)
{
    std::sort(xs.begin(), xs.end());
    return xs.empty() ? 0 : xs[xs.size() / 2];
}

inline std::int64_t elapsed_ms(std::chrono::steady_clock::time_point t0)
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
}

inline bool mutually_aware(::asio::io_context &io, asio_node &a, const plexus::node_id &id_a, asio_node &b, const plexus::node_id &id_b, std::chrono::milliseconds bound)
{
    return plexus::testing::pump_until(
            io,
            [&]
            {
                return plexus::testing::inspect(a).engine().awareness().routes().peers().contains(id_b) &&
                        plexus::testing::inspect(b).engine().awareness().routes().peers().contains(id_a);
            },
            bound);
}

}

#endif
