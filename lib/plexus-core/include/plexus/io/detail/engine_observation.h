#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ENGINE_OBSERVATION_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ENGINE_OBSERVATION_H

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/observer_fanout.h"
#include "plexus/io/detail/graph_change_hub.h"
#include "plexus/io/detail/lifecycle_announcer.h"

#include "plexus/io/observer.h"
#include "plexus/io/capture_policy.h"
#include "plexus/io/peer_liveliness.h"
#include "plexus/io/liveliness_options.h"

namespace plexus::io::detail {

// The capture, liveliness and graph gates count the interest each observer declares, through the fan-out's interest
// hook, so an observer added or removed through fanout() raises or lowers every gate it observes.
template<typename Policy, typename GraphChangeLog, typename ArbiterStorage>
class engine_observation
{
public:
    using fanout_type    = observer_fanout<Policy>;
    using graph_hub_type = graph_change_hub<GraphChangeLog, fanout_type>;
    using arbiter_type   = peer_liveliness<ArbiterStorage>;

    engine_observation(typename Policy::executor_type executor, pending_ops &ops, const liveliness_options &liveliness)
            : m_fanout(executor, ops)
            , m_graph(m_fanout)
            , m_arbiter(liveliness)
            , m_capture()
            , m_announcer(m_fanout)
    {
        m_fanout.on_interest_changed([this](const observer &o, bool added) { note_interest(o, added); });
    }

    engine_observation(const engine_observation &)            = delete;
    engine_observation &operator=(const engine_observation &) = delete;

    fanout_type &fanout() noexcept
    {
        return m_fanout;
    }

    graph_hub_type &graph() noexcept
    {
        return m_graph;
    }

    const graph_hub_type &graph() const noexcept
    {
        return m_graph;
    }

    arbiter_type &arbiter() noexcept
    {
        return m_arbiter;
    }

    capture_policy &capture() noexcept
    {
        return m_capture;
    }

    lifecycle_announcer<Policy> &announcer() noexcept
    {
        return m_announcer;
    }

private:
    fanout_type m_fanout;
    graph_hub_type m_graph;
    arbiter_type m_arbiter;
    capture_policy m_capture;
    lifecycle_announcer<Policy> m_announcer;

    void note_interest(const observer &o, bool added)
    {
        if(o.observes_data_path())
            added ? m_capture.add_observer() : m_capture.remove_observer();
        if(o.observes_liveliness())
            added ? m_arbiter.add_subscriber() : m_arbiter.remove_subscriber();
        if(o.observes_graph())
            added ? m_graph.add_subscriber() : m_graph.remove_subscriber();
    }
};

}

#endif
