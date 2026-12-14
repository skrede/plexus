#ifndef HPP_GUARD_TESTS_ORACLE_ORACLE_STATION_H
#define HPP_GUARD_TESTS_ORACLE_ORACLE_STATION_H

#include "oracle_policy.h"
#include "transcript_writer.h"
#include "transcript_observer.h"

#include "plexus/node_id.h"
#include "plexus/node_options.h"
#include "plexus/wire_capture_qos.h"

#include "plexus/discovery/discovery.h"

#include "plexus/testing/inspect.h"

#include <span>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace oracle {

inline constexpr std::chrono::milliseconds k_tick{25};

inline plexus::node_id node_id_of(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

inline plexus::node_options oracle_options(std::uint8_t seed, bool eager)
{
    plexus::node_options opts;
    opts.reconnect    = plexus::io::reconnect_options{std::chrono::milliseconds(50), std::chrono::milliseconds(400), std::nullopt, std::nullopt};
    opts.redial_seed  = seed;
    opts.dial_eagerly = eager;
    opts.wire         = plexus::wire_capture_qos{.enabled = true, .position = plexus::wire_crypto_position::cleartext};
    return opts;
}

inline std::span<const std::byte> as_bytes(std::string_view text)
{
    return {reinterpret_cast<const std::byte *>(text.data()), text.size()};
}

// Every corpus step drains at the current virtual instant, then advances the clock in fixed ticks and drains after
// each, so timers fire at the same virtual instants on every run.
inline void settle(oracle_env &env, transcript_writer &out, std::string_view step, std::int32_t ticks = 4)
{
    out.step(step);
    env.ex.drain();
    for(std::int32_t i = 0; i < ticks; ++i)
    {
        test_clock::advance(k_tick);
        env.ex.drain();
    }
}

// One node on the bus with its wire-capturing transport and its transcript observer. The observer is declared
// before the node, so it outlives the engine that holds it.
template<typename Node>
class station
{
public:
    station(oracle_env &env, plexus::discovery::discovery &disc, transcript_writer &out, std::string_view label, std::uint8_t seed, bool eager)
            : m_inner(env.ex, env.bus)
            , m_outer(m_inner)
            , m_observer(out, label)
            , m_node(env.ex, disc, node_id_of(seed), m_outer, oracle_options(seed, eager))
    {
        plexus::testing::inspect(m_node).engine().observation().fanout().add(m_observer);
    }

    station(const station &)            = delete;
    station &operator=(const station &) = delete;

    Node &node() noexcept
    {
        return m_node;
    }

private:
    inner_transport m_inner;
    capture_transport m_outer;
    transcript_observer m_observer;
    Node m_node;
};

}

#endif
