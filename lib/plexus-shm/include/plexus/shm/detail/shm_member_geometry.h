#ifndef HPP_GUARD_PLEXUS_SHM_DETAIL_SHM_MEMBER_GEOMETRY_H
#define HPP_GUARD_PLEXUS_SHM_DETAIL_SHM_MEMBER_GEOMETRY_H

#include "plexus/shm/detail/shm_topic_geometry.h"

#include "plexus/shm/shm_selection.h"

#include "plexus/io/same_host_geometry.h"

#include "plexus/detail/compat.h"

#include <string>
#include <cstddef>
#include <cstdint>

namespace plexus::shm::detail {

// How a shared-memory member sizes its topics' rings and when it upgrades to one. The slab ceiling is the registry's
// own state, so it is set there.
template<typename Registry>
class shm_member_geometry
{
public:
    using resolved_topic_geometry = shm_route_geometry;

    explicit shm_member_geometry(Registry &registry) noexcept
            : m_registry(registry)
            , m_geometry()
            , m_default_geometry()
            , m_upgrade_policy(&default_upgrade_policy)
    {
    }

    shm_member_geometry(const shm_member_geometry &)            = delete;
    shm_member_geometry &operator=(const shm_member_geometry &) = delete;

    // The declaring publisher records its topic's effective per-message size + geometry here,
    // BEFORE the dial/listen that mints the ring.
    void set_topic_geometry(const std::string &fqn, std::size_t effective_bytes, io::same_host_geometry geom)
    {
        topic_set_geometry(m_geometry, fqn, effective_bytes, geom);
    }

    resolved_topic_geometry resolved_geometry_for(const std::string &fqn) const
    {
        return topic_route_geometry(m_geometry, fqn);
    }

    // The per-message route a co-host (peer, topic) pair runs: a message rides the ring when the
    // resolved mode and capacity route it to shm.
    plexus::detail::move_only_function<bool(std::size_t)> companion_route(const std::string &fqn)
    {
        return topic_companion_route(m_geometry, fqn);
    }

    // Raises the slab ceiling above the registry's k_max_ring_slab_bytes default, for a larger reliable ring.
    void set_max_ring_slab_bytes(std::uint64_t bytes) noexcept
    {
        m_registry.set_max_ring_slab_bytes(bytes);
    }

    // The transport-default ring geometry a publisher with no per-topic override resolves against;
    // the default lives on the transport that owns the rings, not on node_options.
    io::same_host_geometry default_geometry() const noexcept
    {
        return m_default_geometry;
    }

    // The upgrade policy the medium coordinator consults on a co-host demand edge. The default
    // engages the upgrade; a deployment supplies a stricter predicate to disable it.
    void set_upgrade_policy(upgrade_policy_fn policy) noexcept
    {
        m_upgrade_policy = policy;
    }

    upgrade_policy_fn upgrade_policy() const noexcept
    {
        return m_upgrade_policy;
    }

protected:
    const shm_geometry_map &topic_geometry() const noexcept
    {
        return m_geometry;
    }

private:
    Registry &m_registry;
    shm_geometry_map m_geometry;
    io::same_host_geometry m_default_geometry;
    upgrade_policy_fn m_upgrade_policy;
};

}

#endif
