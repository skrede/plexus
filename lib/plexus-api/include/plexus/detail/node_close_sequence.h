#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_CLOSE_SEQUENCE_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_CLOSE_SEQUENCE_H

#include "plexus/detail/compat.h"

#include "plexus/node_id.h"

#include "plexus/io/observer.h"
#include "plexus/io/observation_events.h"

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/close_notification.h"

#include <utility>

namespace plexus::detail {

template<typename Policy, typename Engine>
class node_close_sequence
{
public:
    using executor_type = typename Policy::executor_type;

    explicit node_close_sequence(executor_type executor)
            : m_executor(executor)
            , m_ops()
            , m_notification()
    {
    }

    node_close_sequence(const node_close_sequence &)            = delete;
    node_close_sequence &operator=(const node_close_sequence &) = delete;

    io::detail::pending_ops &ops() noexcept
    {
        return m_ops;
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_notification.install(std::move(cb));
        notify();
    }

    // The sequence is itself one operation of the node, so the node settles only after it and after its engine and self
    // channel have; a callback that closes again finds the node closing.
    template<typename Discovery, typename SelfRoute>
    void close(Engine &engine, io::observer &watch, Discovery &discovery, SelfRoute &self_route, const plexus::node_id &id)
    {
        if(m_ops.closing())
            return;
        m_ops.begin();
        m_ops.close();
        m_ops.on_settled([this] { notify(); });
        discovery.stop();
        post_destroyed_edge(engine, watch, id);
        self_route.close(engine, m_ops);
        io::detail::hold_until_settled(m_ops, engine.pending());
        engine.close();
        m_ops.end();
    }

    // The stop and the post are wrapped apart, so a throwing user stop() cannot skip the destroyed edge; a closed node
    // did both when it closed.
    template<typename Discovery>
    static void withdraw_unclosed(Engine &engine, io::observer &watch, Discovery &discovery, const plexus::node_id &id) noexcept
    {
        if(engine.pending().closing())
            return;
#if defined(__cpp_exceptions)
        try
        {
            discovery.stop();
        }
        catch(...)
        {
        }
        try
        {
            post_destroyed_edge(engine, watch, id);
        }
        catch(...)
        {
        }
#else
        discovery.stop();
        post_destroyed_edge(engine, watch, id);
#endif
    }

private:
    executor_type m_executor;
    io::detail::pending_ops m_ops;
    io::detail::close_notification m_notification;

    void notify()
    {
        if(m_ops.settled())
            m_notification.notify([this](auto notify) { Policy::post(m_executor, std::move(notify)); });
    }

    // The peer watcher is deregistered first, so the destroyed edge's observer snapshot (captured in place of the engine,
    // which may be destroyed before the executor runs the closure) holds only externally-owned observers.
    static void post_destroyed_edge(Engine &engine, io::observer &watch, const plexus::node_id &id)
    {
        engine.observation().fanout().remove(watch);
        engine.observation().fanout().post_participant_teardown({io::participant_edge::destroyed, id});
    }
};

}

#endif
