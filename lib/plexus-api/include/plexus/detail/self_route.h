#ifndef HPP_GUARD_PLEXUS_DETAIL_SELF_ROUTE_H
#define HPP_GUARD_PLEXUS_DETAIL_SELF_ROUTE_H

#include "plexus/detail/compat.h"
#include "plexus/detail/local_presence.h"
#include "plexus/detail/node_subscriptions.h"

#include "plexus/io/polymorphic_byte_channel.h"
#include "plexus/io/process_loopback_channel.h"
#include "plexus/io/reference_channel_adapter.h"

#include "plexus/io/detail/pending_ops.h"

#include <memory>
#include <string>
#include <utility>
#include <string_view>
#include <type_traits>
#include <unordered_map>

namespace plexus::detail {

// The node-owned self-route, attached to the node's own forwarder so a publish reaches a same-node subscriber. It is
// only wired when the pack carries an intra-node transport; on any other node the channel is idle.
template<typename Policy, typename Engine, bool Erased, bool ShmCarrier>
class self_route
{
    // The zero-size stand-in a single-transport node carries in place of the erased wrapper: the concrete loopback
    // channel IS the engine channel there, so no wrapper is needed.
    struct no_wrapper
    {
    };

    using channel_type = typename Engine::channel_type;
    using route_holder = std::conditional_t<Erased, io::polymorphic_byte_channel, no_wrapper>;

public:
    self_route(typename Policy::executor_type executor, const std::string &service_name)
            : m_channel(executor, service_name)
            , m_route(make_route(m_channel))
            , m_carriers()
    {
    }

    self_route(const self_route &)            = delete;
    self_route &operator=(const self_route &) = delete;

    // The registry-facing self-route: the concrete loopback channel on a single-transport node, or the
    // reference-adapter wrapper (the registry's polymorphic_byte_channel) on a multi-transport one.
    channel_type &route() noexcept
    {
        if constexpr(Erased)
            return m_route;
        else
            return m_channel;
    }

    template<typename OnObject, typename OnData>
    void bind(OnObject on_object, OnData on_data)
    {
        m_channel.on_object(std::move(on_object));
        m_channel.on_data(std::move(on_data));
    }

    // The shm self-ring mints/holds an OS region, so it engages ONLY when a same-node publisher AND
    // subscriber coexist for the fqn (true self-traffic) — a node talking to a distinct-host peer
    // creates no region. Idempotent: re-driven from all four pub/sub seams to converge on the state.
    template<typename Install>
    void sync(Engine &engine, const local_presence<Engine> &presence, const subscription_table &subscriptions, std::string_view fqn, Install &&install)
    {
        const std::string key{fqn};
        const bool want = presence.publishes(key) && subscriptions.any_for(fqn);
        const bool have = m_carriers.contains(key);
        if(want && !have)
            install(key);
        else if(!want && have)
            teardown(engine, key);
    }

    void add_carrier(const std::string &fqn, std::shared_ptr<void> reader)
    {
        m_carriers.insert_or_assign(fqn, std::move(reader));
    }

    // Either order of a medium loss is safe: the coordinator's release already cleared every forwarder record of the lane,
    // and this teardown then finds none.
    void teardown(Engine &engine, const std::string &fqn)
    {
        auto it = m_carriers.find(fqn);
        if(it == m_carriers.end())
            return;
        if(channel_type *lane = engine.upgrade().coordinator().self_channel(fqn))
            engine.messages().detach_local(fqn, *lane);
        m_carriers.erase(it);
        engine.upgrade().coordinator().release_self(fqn);
    }

    // The self channel counts as one operation of the node until its own notification.
    void close(Engine &engine, io::detail::pending_ops &ops)
    {
        if constexpr(ShmCarrier)
            while(!m_carriers.empty())
            {
                const std::string fqn = m_carriers.begin()->first;
                teardown(engine, fqn);
            }
        ops.begin();
        m_channel.on_closed([&ops] { ops.end(); });
        m_channel.close();
    }

private:
    io::process_loopback_channel<Policy> m_channel;
    PLEXUS_NO_UNIQUE_ADDRESS route_holder m_route;
    // The read half of each topic's shm self-carrier (the fallback self-route when no intra-node transport serves
    // self); its write half is the coordinator's lane for the topic.
    std::unordered_map<std::string, std::shared_ptr<void>> m_carriers;

    // The multi-transport registry holds reference_wrapper<polymorphic_byte_channel>, so the concrete channel is
    // erased behind a non-owning adapter and the registry binds to a stable node-owned object.
    static route_holder make_route(io::process_loopback_channel<Policy> &channel)
    {
        if constexpr(Erased)
            return route_holder{std::make_unique<io::reference_channel_adapter<io::process_loopback_channel<Policy>>>(channel)};
        else
            return route_holder{};
    }
};

}

#endif
