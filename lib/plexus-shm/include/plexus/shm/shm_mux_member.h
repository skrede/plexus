#ifndef HPP_GUARD_PLEXUS_SHM_SHM_MUX_MEMBER_H
#define HPP_GUARD_PLEXUS_SHM_SHM_MUX_MEMBER_H

#include "plexus/shm/region_naming.h"
#include "plexus/shm/ring_geometry.h"
#include "plexus/shm/notifier_concept.h"
#include "plexus/shm/shm_byte_channel.h"
#include "plexus/shm/shm_topic_registry.h"
#include "plexus/shm/shm_preference_hook.h"
#include "plexus/shm/region_broker_concept.h"
#include "plexus/shm/shm_companion_consumer.h"

#include "plexus/shm/detail/shm_companion.h"
#include "plexus/shm/detail/shm_mux_acquire.h"
#include "plexus/shm/detail/shm_member_geometry.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/congestion.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/reliability.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"
#include "plexus/io/same_host_geometry.h"
#include "plexus/io/transport_selector.h"
#include "plexus/io/multiplexing_transport.h"

#include "plexus/io/detail/retiring_table.h"
#include "plexus/io/detail/transport_sinks.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/expected.h"

#include <array>
#include <memory>
#include <string>
#include <cstdint>
#include <utility>
#include <string_view>

namespace plexus::shm {

// The shared-memory mux member, a local-tier transport beside AF_UNIX. dial(ep) demand-acquires this node's ring for the
// topic (ep.address is the fqn) and mints an shm_byte_channel, else fires on_dial_failed; listen(ep) is the creator side.
// It owns the registry and the post its channels notify through, and borrows the broker; no POSIX or asio header.
template<typename Broker, typename Notifier>
    requires region_broker<Broker> && notifier<Notifier>
class shm_mux_member : public detail::shm_member_geometry<shm_topic_registry<Broker, Notifier>>, protected io::detail::transport_sinks<shm_byte_channel<Broker, Notifier>>
{
    using geometry_type = detail::shm_member_geometry<shm_topic_registry<Broker, Notifier>>;
    using sinks_type    = io::detail::transport_sinks<shm_byte_channel<Broker, Notifier>>;

public:
    using channel_type    = shm_byte_channel<Broker, Notifier>;
    using registry_type   = shm_topic_registry<Broker, Notifier>;
    using consumer_type   = shm_companion_consumer<Broker, Notifier>;
    using notifier_binder = typename registry_type::notifier_binder;

    static constexpr std::array<std::string_view, 1> mux_schemes{"shm"};
    static constexpr io::transport_kind mux_tier = io::transport_kind::local;
    static constexpr bool mux_prefers_local_fast = true;

    // A distinct region_ns isolates this application's same-host rings from unrelated apps; empty shares them.
    shm_mux_member(Broker &broker, post_fn post, io::reliability rel, io::congestion cong, notifier_binder bind_notifier = registry_type::default_notifier_binder(),
                   std::string region_ns = {}) noexcept
            : geometry_type(m_registry)
            , sinks_type([this](plexus::detail::move_only_function<void()> fn) { m_post(std::move(fn)); })
            , m_registry(broker, rel, cong, std::move(bind_notifier), k_max_ring_slab_bytes, std::move(region_ns))
            , m_post(std::move(post))
            , m_self()
            , m_retiring()
    {
    }

    shm_mux_member(const shm_mux_member &)            = delete;
    shm_mux_member &operator=(const shm_mux_member &) = delete;

    using sinks_type::on_accepted;
    using sinks_type::on_closed;
    using sinks_type::on_dial_failed;
    using sinks_type::on_dialed;
    using sinks_type::on_error;

    io::listen_result listen(const io::endpoint &ep)
    {
        auto ch = detail::mux_open(*this, ep, ring_role::both);
        if(!ch)
            return plexus::detail::unexpected(io::io_error::connection_refused);
        m_retiring.deliver_or_retire(this->accepted_sink(), std::move(ch));
        return io::bound_endpoint{ep, 0, false};
    }

    void dial(const io::endpoint &ep, io::dial_token token = {})
    {
        auto ch = detail::mux_open(*this, ep, ring_role::both);
        if(!ch)
            return this->report_dial_failed(ep, io::io_error::connection_refused, token);
        m_retiring.deliver_or_retire(this->dialed_sink(), std::move(ch), ep, token);
    }

    // A dial settles on the call, so none is ever pending.
    void cancel_dial(const io::endpoint &, io::dial_token = {})
    {
    }

    void set_accept_config(const io::accept_config &)
    {
    }

    void close()
    {
        this->notify_closed();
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

    // The receive half of the companion model: attach the publisher's request-direction ring as a CONSUMER; nullptr when no
    // ring exists yet or on a broker failure. The framed bytes are header-on, so the caller feeds them into the SAME receive
    // entry the wire session feeds. lost runs if the ring's waiter is lost.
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

    io::fallback_reason last_fallback_reason() const noexcept
    {
        return detail::fallback_of(m_registry.last_acquire_failure());
    }

    // The runtime-acquire selection hook this member contributes to a multi-candidate local tier: prefer the ring when it
    // acquires, else fall back to the stream. The node drives it generically, so it never names an shm selection symbol.
    io::selection_hook companion_selection_hook()
    {
        return prefer_upgradeable_hook(*this);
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
};

}

#endif
