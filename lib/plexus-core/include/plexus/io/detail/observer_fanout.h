#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_OBSERVER_FANOUT_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_OBSERVER_FANOUT_H

#include "plexus/io/detail/drop_event.h"
#include "plexus/io/detail/pending_ops.h"

#include "plexus/io/observer.h"
#include "plexus/io/security_event.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/peer_liveliness_event.h"

#include "plexus/io/recording/wire_record.h"

#include "plexus/graph/graph_change.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include <span>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>
#include <functional>
#include <string_view>

namespace plexus::io::detail {

// The posted observer fan-out discipline. Every edge is POSTED on the BORROWED executor over a
// SNAPSHOT of the observer list: a callback that (un)registers an observer mutates the live list
// without invalidating the in-flight iteration — a same-turn remove is honored, a same-turn add
// takes effect on the next posted edge.
template<typename Policy>
class observer_fanout
{
    struct security_fan : observer
    {
        observer_fanout &fanout;

        explicit security_fan(observer_fanout &f)
                : fanout(f)
        {
        }

        void on_security(const security_event &ev) override
        {
            fanout.post_security(ev);
        }
    };

public:
    observer_fanout(typename Policy::executor_type executor, pending_ops &ops)
            : m_ops(ops)
            , m_security{*this}
            , m_executor(executor)
            , m_observers()
            , m_on_interest_changed_cb()
    {
    }

    observer_fanout(const observer_fanout &)            = delete;
    observer_fanout &operator=(const observer_fanout &) = delete;

    observer &security_observer() noexcept
    {
        return m_security;
    }

    void add(observer &o)
    {
        if(std::any_of(m_observers.begin(), m_observers.end(), [&](const std::reference_wrapper<observer> &w) { return &w.get() == &o; }))
            return;
        m_observers.emplace_back(o);
        if(m_on_interest_changed_cb)
            m_on_interest_changed_cb(o, true);
    }

    void remove(observer &o)
    {
        const auto erased = std::erase_if(m_observers, [&](const std::reference_wrapper<observer> &w) { return &w.get() == &o; });
        if(erased != 0 && m_on_interest_changed_cb)
            m_on_interest_changed_cb(o, false);
    }

    void on_interest_changed(plexus::detail::move_only_function<void(const observer &, bool)> cb)
    {
        m_on_interest_changed_cb = std::move(cb);
    }

    // Each post is one operation of the engine, so a closing engine settles only after the last of them ran; a settled
    // engine posts nothing more.
    template<typename Fn>
    void post_counted(Fn fn)
    {
        if(m_ops.settled())
            return;
        m_ops.begin();
        Policy::post(m_executor,
                     [this, fn = std::move(fn)]() mutable
                     {
                         m_ops.end();
                         fn(*this);
                     });
    }

    // Skip any observer unregistered mid-turn so a callback may safely (un)register without corrupting
    // the fan-out.
    template<typename Deliver>
    void fan_out(Deliver deliver)
    {
        const auto snapshot = m_observers;
        for(observer &o : snapshot)
            if(std::any_of(m_observers.begin(), m_observers.end(), [&](const std::reference_wrapper<observer> &w) { return &w.get() == &o; }))
                deliver(o);
    }

    // Walks the live observer list by index, not over a snapshot: a snapshot copy would allocate on every graph wakeup
    // and the coarse path must stay allocation-free, while indexing survives a callback that (un)registers an observer.
    void fan_graph(std::uint64_t gen, std::span<const graph::graph_change> deltas)
    {
        for(std::size_t i = 0; i < m_observers.size(); ++i)
            m_observers[i].get().on_graph_changed(gen);
        for(std::size_t i = 0; i < m_observers.size(); ++i)
        {
            observer &o = m_observers[i].get();
            if(o.observes_graph())
                for(const graph::graph_change &delta : deltas)
                    o.on_graph_delta(delta);
        }
    }

    void post_participant(const participant_event &ev)
    {
        post_counted([ev](observer_fanout &f) { f.fan_out([&](observer &o) { o.on_participant(ev); }); });
    }

    void post_endpoint(std::string_view fqn, const endpoint_event &ev)
    {
        post_counted([fqn = std::string{fqn}, ev](observer_fanout &f) { f.fan_out([&](observer &o) { o.on_endpoint(fqn, ev); }); });
    }

    void post_participant_teardown(const participant_event &ev)
    {
        Policy::post(m_executor,
                     [snapshot = m_observers, ev]
                     {
                         for(observer &o : snapshot)
                             o.on_participant(ev);
                     });
    }

    // The indirection that keeps a per-packet drop site off the synchronous observer path.
    void post_drop(const drop_event &ev)
    {
        post_counted([ev](observer_fanout &f) { f.fan_out([&](observer &o) { o.on_drop(ev); }); });
    }

    // Never inline from the session's teardown/refusal frame.
    void post_security(const security_event &ev)
    {
        post_counted([ev](observer_fanout &f) { f.fan_out([&](observer &o) { o.on_security(ev); }); });
    }

    // The fused verdict edge: posted on the borrowed executor over the observer snapshot, never inline —
    // the same drop-flood guard as every other edge, since a teardown frame can settle the verdict.
    void post_liveliness(const peer_liveliness_event &ev)
    {
        post_counted([ev](observer_fanout &f) { f.fan_out([&](observer &o) { o.on_peer_liveliness(ev); }); });
    }

    // Keeps the single-writer ring discipline (push only on the executor turn, never the io thread).
    // The span into io-thread-owned bytes does NOT survive the post, so the frame is COPIED into an
    // owned buffer carried BY MOVE into the turn and the span rebuilt over it. This copy-into-turn is
    // the inherent every-packet cost of wire capture.
    void post_wire(recording::wire_direction dir, std::uint64_t seq, const node_id &peer, std::span<const std::byte> bytes)
    {
        std::vector<std::byte> owned(bytes.begin(), bytes.end());
        post_counted(
                [dir, seq, peer, owned = std::move(owned)](observer_fanout &f)
                {
                    const recording::wire_record rec{dir, seq, peer, 0u, std::span<const std::byte>{owned}};
                    f.fan_out([&](observer &o) { o.on_wire(rec); });
                });
    }

private:
    pending_ops &m_ops;
    security_fan m_security;
    typename Policy::executor_type m_executor;
    std::vector<std::reference_wrapper<observer>> m_observers;
    plexus::detail::move_only_function<void(const observer &, bool)> m_on_interest_changed_cb;
};

}

#endif
