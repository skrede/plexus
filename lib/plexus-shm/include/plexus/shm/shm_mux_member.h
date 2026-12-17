#ifndef HPP_GUARD_PLEXUS_SHM_SHM_MUX_MEMBER_H
#define HPP_GUARD_PLEXUS_SHM_SHM_MUX_MEMBER_H

#include "plexus/shm/region_naming.h"
#include "plexus/shm/ring_geometry.h"
#include "plexus/shm/shm_selection.h"
#include "plexus/shm/notifier_concept.h"
#include "plexus/shm/shm_byte_channel.h"
#include "plexus/shm/shm_topic_registry.h"
#include "plexus/shm/shm_preference_hook.h"
#include "plexus/shm/region_broker_concept.h"
#include "plexus/shm/shm_companion_consumer.h"

#include "plexus/shm/detail/shm_companion.h"
#include "plexus/shm/detail/shm_mux_acquire.h"
#include "plexus/shm/detail/shm_topic_geometry.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"
#include "plexus/io/reliability.h"
#include "plexus/io/byte_channel.h"
#include "plexus/io/same_host_geometry.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/multiplexing_transport.h"

#include "plexus/io/detail/retiring_table.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include <array>
#include <memory>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

namespace plexus::shm {

// The shared-memory mux member, a local-tier transport beside AF_UNIX. dial(ep) demand-acquires this node's ring for the
// topic (ep.address is the fqn) and mints an shm_byte_channel, else fires on_dial_failed; listen(ep) is the creator side.
// It owns the registry and the post its channels notify through, and borrows the broker; no POSIX or asio header.
template<typename Broker, typename Notifier>
    requires region_broker<Broker> && notifier<Notifier>
class shm_mux_member
{
public:
    using channel_type    = shm_byte_channel<Broker, Notifier>;
    using registry_type   = shm_topic_registry<Broker, Notifier>;
    using consumer_type   = shm_companion_consumer<Broker, Notifier>;
    using notifier_binder = typename registry_type::notifier_binder;

    using resolved_topic_geometry = detail::shm_route_geometry;

    static constexpr std::array<std::string_view, 1> mux_schemes{"shm"};
    static constexpr io::transport_kind mux_tier = io::transport_kind::local;
    static constexpr bool mux_prefers_local_fast = true;

    // A distinct region_ns isolates this application's same-host rings from unrelated apps; empty shares them.
    shm_mux_member(Broker &broker, post_fn post, io::reliability rel, io::congestion cong, notifier_binder bind_notifier = registry_type::default_notifier_binder(),
                   std::string region_ns = {}) noexcept
            : m_registry(broker, rel, cong, std::move(bind_notifier), k_max_ring_slab_bytes, std::move(region_ns))
            , m_post(std::move(post))
            , m_self()
            , m_retiring()
    {
    }

    shm_mux_member(const shm_mux_member &)            = delete;
    shm_mux_member &operator=(const shm_mux_member &) = delete;

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<channel_type>)> cb)
    {
        m_on_accepted_cb = std::move(cb);
    }

    void on_dialed(plexus::detail::move_only_function<void(std::unique_ptr<channel_type>, const io::endpoint &)> cb)
    {
        m_on_dialed_cb = std::move(cb);
    }

    void on_dial_failed(plexus::detail::move_only_function<void(const io::endpoint &, io::io_error)> cb)
    {
        m_on_dial_failed_cb = std::move(cb);
    }

    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_on_error_cb = std::move(cb);
    }

    void listen(const io::endpoint &ep)
    {
        m_retiring.deliver_or_retire(m_on_accepted_cb, detail::mux_open(*this, ep, ring_role::both));
    }

    // Carries the dialed io::endpoint back so the engine correlates the completion to its slot.
    void dial(const io::endpoint &ep)
    {
        auto ch = detail::mux_open(*this, ep, ring_role::both);
        if(!ch)
            return report_dial_fail(ep, io::io_error::connection_refused);
        m_retiring.deliver_or_retire(m_on_dialed_cb, std::move(ch), ep);
    }

    void close()
    {
    }

    // A successful probe LEAVES the ring acquired so the following dial reuses the SAME ring with no churn; if the hook
    // then declines, abandon() drops the bump. A wire_fallback topic declines OUTRIGHT (no acquire): its recorded session
    // channel MUST be the wire so an over-cap message always has a reliable fallback.
    bool can_acquire(const io::endpoint &ep)
    {
        const auto g = detail::mux_resolve(*this, ep.address, ring_direction::request);
        if(g.mode == io::ring_geometry_mode::wire_fallback)
            return false;
        return m_registry.acquire(ep.address, ring_direction::request, m_self, ring_role::both, g.max_payload, g.mode, g.consumer_capacity) != acquire_result::failed;
    }

    // Drop a held probe bump the dial did not consume, keeping the refcount honest.
    void abandon(const io::endpoint &ep)
    {
        m_registry.release(ep.address, ring_direction::request, m_self, ring_role::both);
    }

    // The additive fast path a co-host (peer, topic) pair runs ALONGSIDE its wire session. Unlike can_acquire it mints for
    // ANY provisioned mode (the wire stays the recorded fail-safe). The returned channel holds the ring as its producer only,
    // registering no cursor, and releases it on destruction; lost runs if the ring's waiter is lost.
    std::unique_ptr<channel_type> mint_companion(const std::string &fqn, waiter_loss::lost_fn lost)
    {
        return detail::companion_send(*this, fqn, std::move(lost));
    }

    // The receive half of the companion model: attach the publisher's request-direction ring as a CONSUMER and install
    // on_frame as the entry's consumer sink. Returns an RAII handle whose destruction clears the sink and releases its hold
    // (the last release unmaps); nullptr when no ring exists yet or on a broker failure. The framed bytes are header-on, so
    // the caller feeds them into the SAME receive entry the wire session feeds. lost runs if the ring's waiter is lost.
    std::unique_ptr<consumer_type> mint_receive_companion(const std::string &fqn, const node_id &publisher, waiter_loss::lost_fn lost)
    {
        return detail::companion_receive(*this, fqn, publisher, std::move(lost));
    }

    // Places a reader of the fqn's send ring at the newest message this node wrote; false when it cannot.
    plexus::detail::move_only_function<bool(io::reader_claim)> companion_place(const std::string &fqn)
    {
        return [this, fqn](io::reader_claim reader) { return detail::companion_place(*this, fqn, reader); };
    }

    // The node binds its own id and universe before any ring is minted: its send rings carry its id, and every ring name
    // carries the universe.
    void bind_node(const node_id &self, std::uint32_t universe) noexcept
    {
        m_self = self;
        m_registry.bind_universe(universe);
    }

    const node_id &self_id() const noexcept
    {
        return m_self;
    }

    registry_type &registry() noexcept
    {
        return m_registry;
    }

    // Why the last companion mint or receive attach on this member was declined.
    io::fallback_reason last_fallback_reason() const noexcept
    {
        return detail::fallback_of(m_registry.last_acquire_failure());
    }

    // The declaring publisher records its topic's effective per-message size + geometry here,
    // BEFORE the dial/listen that mints the ring.
    void set_topic_geometry(const std::string &fqn, std::size_t effective_bytes, io::same_host_geometry geom)
    {
        detail::topic_set_geometry(m_geometry, fqn, effective_bytes, geom);
    }

    resolved_topic_geometry resolved_geometry_for(const std::string &fqn) const
    {
        return detail::topic_route_geometry(m_geometry, fqn);
    }

    // The runtime-acquire selection hook this member contributes to a multi-candidate local tier: prefer the ring when it
    // acquires, else fall back to the stream. The node drives it generically, so it never names an shm selection symbol.
    io::selection_hook companion_selection_hook()
    {
        return prefer_upgradeable_hook(*this);
    }

    // The per-message route a co-host (peer, topic) pair runs: a message rides the ring when the
    // resolved mode and capacity route it to shm.
    plexus::detail::move_only_function<bool(std::size_t)> companion_route(const std::string &fqn)
    {
        return detail::topic_companion_route(m_geometry, fqn);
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

private:
    template<typename M>
    friend auto detail::mux_open(M &, const io::endpoint &, shm::ring_role, shm::waiter_loss::lost_fn) -> std::unique_ptr<typename M::channel_type>;
    template<typename M>
    friend detail::shm_resolved_geometry detail::mux_resolve(const M &, const std::string &, shm::ring_direction);

    registry_type m_registry;
    post_fn m_post;
    node_id m_self;
    io::detail::retiring_table<channel_type> m_retiring;
    detail::shm_geometry_map m_geometry;
    io::same_host_geometry m_default_geometry;
    upgrade_policy_fn m_upgrade_policy{&default_upgrade_policy};
    plexus::detail::move_only_function<void(std::unique_ptr<channel_type>)> m_on_accepted_cb;
    plexus::detail::move_only_function<void(std::unique_ptr<channel_type>, const io::endpoint &)> m_on_dialed_cb;
    plexus::detail::move_only_function<void(const io::endpoint &, io::io_error)> m_on_dial_failed_cb;
    plexus::detail::move_only_function<void(io::io_error)> m_on_error_cb;

    void report_dial_fail(const io::endpoint &ep, io::io_error e)
    {
        if(m_on_dial_failed_cb)
            m_on_dial_failed_cb(ep, e);
    }
};

}

#endif
