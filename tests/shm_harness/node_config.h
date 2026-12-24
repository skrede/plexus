#ifndef HPP_GUARD_TESTS_SHM_HARNESS_NODE_CONFIG_H
#define HPP_GUARD_TESTS_SHM_HARNESS_NODE_CONFIG_H

#include "child_args.h"
#include "launch_helpers.h"
#include "topology_block.h"

#include "plexus/node_id.h"
#include "plexus/topic_qos.h"
#include "plexus/node_options.h"

#include "plexus/discovery/discovery.h"
#include "plexus/discovery/contact_card.h"
#include "plexus/discovery/static_discovery.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/same_host_geometry.h"

#include <atomic>
#include <chrono>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace shm_harness {

inline plexus::node_id harness_id(std::uint32_t index)
{
    plexus::node_id id{};
    id[0] = std::byte(0x40 + index);
    return id;
}

inline std::vector<plexus::node_id> harness_ids(std::uint32_t count)
{
    std::vector<plexus::node_id> ids;
    for(std::uint32_t index = 0; index < count; ++index)
        ids.push_back(harness_id(index));
    return ids;
}

// One-way wiring gives only the higher-indexed node of each pair the other's card, so exactly one side dials; crossed
// wiring gives every node every card, so both sides of each pair dial.
inline bool dials(const node_args &args, std::uint32_t peer)
{
    return peer != args.index && (args.crossed || peer < args.index);
}

inline plexus::discovery::service_info peer_card(std::uint32_t peer, std::uint16_t port)
{
    const auto card = plexus::discovery::assemble_contact_card(harness_id(peer), {{"tcp", port}});
    return {"shm_harness." + std::to_string(peer), plexus::io::endpoint{"", "127.0.0.1"}, card};
}

// A card is repeated until its peer is connected, as network discovery repeats its announcements: a slot that still holds
// an old session or a dial in flight ignores a card that moves its peer to another port.
class peer_cards
{
public:
    peer_cards(plexus::discovery::static_discovery &disc, topology_block &block, const node_args &args)
            : m_args(args)
            , m_block(block)
            , m_disc(disc)
            , m_next(std::chrono::steady_clock::now())
    {
    }

    template<typename Connected>
    void announce(Connected connected)
    {
        const auto now = std::chrono::steady_clock::now();
        if(now < m_next)
            return;
        for(std::uint32_t peer = 0; peer < m_args.count; ++peer)
        {
            const std::uint32_t port = bound_port(peer);
            if(!dials(m_args, peer) || port == 0 || connected(peer))
                continue;
            m_disc.advertise(peer_card(peer, static_cast<std::uint16_t>(port)));
            m_block.nodes[peer].dialed_by.fetch_or(1u << m_args.index, std::memory_order_acq_rel);
            m_next = now + std::chrono::milliseconds(20);
        }
    }

    bool wait_dialed_back(std::chrono::milliseconds bound) const
    {
        return wait_until([this] { return !m_args.crossed || dialed_back(); }, bound);
    }

private:
    const node_args &m_args;
    topology_block &m_block;
    plexus::discovery::static_discovery &m_disc;
    std::chrono::steady_clock::time_point m_next;

    std::uint32_t bound_port(std::uint32_t peer) const
    {
        return m_block.nodes[peer].bound_port.load(std::memory_order_acquire);
    }

    bool dialed_back() const
    {
        const std::uint32_t dialers = m_block.nodes[m_args.index].dialed_by.load(std::memory_order_acquire);
        for(std::uint32_t peer = 0; peer < m_args.count; ++peer)
        {
            if(peer != m_args.index && bound_port(peer) != 0 && (dialers & (1u << peer)) == 0)
                return false;
        }
        return true;
    }
};

inline plexus::node_options dial_opts()
{
    using namespace std::chrono_literals;
    plexus::node_options opts;
    opts.reconnect    = plexus::io::reconnect_options{20ms, 500ms, std::nullopt, std::nullopt};
    opts.redial_seed  = 0xC0FFEEu;
    opts.dial_eagerly = true;
    return opts;
}

inline plexus::topic_qos topic_qos_for(bool hint)
{
    plexus::topic_qos qos;
    qos.dispatch = hint ? plexus::io::dispatch_hint::frequent : plexus::io::dispatch_hint::none;
    return qos;
}

inline plexus::io::subscriber_qos subscriber_qos_for(bool hint)
{
    plexus::io::subscriber_qos qos;
    qos.dispatch = hint ? plexus::io::dispatch_hint::frequent : plexus::io::dispatch_hint::none;
    return qos;
}

// The publisher's own ring geometry; only single_reader overrides the default.
inline std::optional<plexus::io::same_host_geometry> ring_geometry_for(const node_args &args)
{
    if(args.composition != composition_name(node_composition::single_reader))
        return std::nullopt;
    return plexus::io::same_host_geometry{1, plexus::io::ring_geometry_mode::reliable_preserving};
}

}

#endif
