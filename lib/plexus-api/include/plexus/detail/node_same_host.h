#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_SAME_HOST_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_SAME_HOST_H

#include "plexus/detail/node_upgrade_wiring.h"

#include "plexus/node_id.h"

#include "plexus/io/same_host_geometry.h"

#include <string>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <type_traits>

namespace plexus::detail {

template<typename M>
constexpr bool member_has_shm_ring = requires(M &m) { m.set_topic_geometry(std::string{}, std::size_t{}, m.default_geometry()); };

template<typename... Transports>
constexpr std::size_t shm_member_count = (static_cast<std::size_t>(member_has_shm_ring<Transports>) + ... + 0);

// True when the pack carries a member with the shm-ring surface — the fallback self-carrier (a
// node-local shm self-ring) is available when no intra-node transport is present to serve self.
template<typename... Transports>
constexpr bool pack_has_shm_member = shm_member_count<Transports...> != 0;

template<typename Leaf, bool Multiplexed>
class node_same_host
{
public:
    explicit node_same_host(Leaf &leaf) noexcept
            : m_leaf(leaf)
    {
    }

    node_same_host(const node_same_host &)            = delete;
    node_same_host &operator=(const node_same_host &) = delete;

    Leaf &leaf() noexcept
    {
        return m_leaf;
    }

    template<typename F>
    void for_each_shm_member(F &&fn)
    {
        if constexpr(!Multiplexed)
        {
            if constexpr(member_has_shm_ring<Leaf>)
                fn(m_leaf);
        }
        else
        {
            m_leaf.for_each_member(
                    [&](auto &m)
                    {
                        using M = std::remove_reference_t<decltype(m)>;
                        if constexpr(member_has_shm_ring<M>)
                            fn(m);
                    });
        }
    }

    void provision_ring(std::string_view fqn, std::size_t effective_bytes, std::optional<io::same_host_geometry> geometry)
    {
        std::string key{fqn};
        for_each_shm_member([&](auto &m) { m.set_topic_geometry(key, effective_bytes, geometry.value_or(m.default_geometry())); });
    }

    // Each shm member learns the node's id and universe before any ring is minted.
    template<typename Engine>
    void install_upgrade_coordinator(Engine &engine, const plexus::node_id &id, std::uint32_t universe)
    {
        for_each_shm_member(
                [&engine, &id, universe](auto &m)
                {
                    m.bind_node(id, universe);
                    engine.upgrade().coordinator().on_policy(m.upgrade_policy());
                    install_same_host_upgrade(engine, m);
                });
    }

    // A member may outlive the node, so the node withdraws the counting its registry reports into before the engine goes.
    void withdraw_fallback_counting()
    {
        for_each_shm_member([](auto &m) { m.registry().on_fallback(nullptr); });
    }

private:
    Leaf &m_leaf;
};

}

#endif
