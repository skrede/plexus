#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_LIFECYCLE_ANNOUNCER_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_LIFECYCLE_ANNOUNCER_H

#include "plexus/io/detail/observer_fanout.h"
#include "plexus/io/detail/peer_announcements.h"

#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/node_id.h"

#include <string>
#include <optional>
#include <string_view>

namespace plexus::io::detail {

template<typename Policy>
class lifecycle_announcer
{
    using fanout_type = observer_fanout<Policy>;

public:
    explicit lifecycle_announcer(fanout_type &fanout)
            : m_announced()
            , m_fanout(fanout)
    {
    }

    lifecycle_announcer(const lifecycle_announcer &)            = delete;
    lifecycle_announcer &operator=(const lifecycle_announcer &) = delete;

    void release_identity(const node_id &id, std::string_view node_name)
    {
        const std::optional<peer_kind> kind = m_announced.note_down(id);
        if(kind)
            post_disconnected(lifecycle_event{lifecycle_edge::disconnected, id, std::string{node_name}, *kind, handshake_outcome::none, disconnect_cause::unspecified});
    }

    // An observer sees an id go up when its first live session completes and down when its last one ends, so a handover
    // between two sessions of one id posts nothing; the engine's own handlers still see every session's edge.
    template<typename CarriesLabel>
    void post_identity_edge(const lifecycle_event &ev, CarriesLabel carries_label)
    {
        switch(ev.edge)
        {
            case lifecycle_edge::connected:
            case lifecycle_edge::reconnected:
                if(m_announced.note_up(ev.id, ev.kind))
                    post_lifecycle_edge(ev);
                return;
            case lifecycle_edge::ready:
                if(m_announced.note_ready(ev.id))
                    post_lifecycle_edge(ev);
                return;
            case lifecycle_edge::disconnected:
                if(!carries_label(ev.node_name) && m_announced.note_down(ev.id))
                    post_lifecycle_edge(ev);
                return;
            case lifecycle_edge::rejected:
                if(ev.id != node_id{} && m_announced.is_up(ev.id) && !carries_label(ev.node_name))
                    release_identity(ev.id, ev.node_name);
                return post_lifecycle_edge(ev);
            case lifecycle_edge::dead:
                return post_lifecycle_edge(ev);
        }
    }

private:
    peer_announcements m_announced;
    fanout_type &m_fanout;

    void post_edge(const lifecycle_event &ev, void (observer::*edge)(const node_id &, std::string_view, peer_kind))
    {
        m_fanout.post_counted([ev, edge](fanout_type &f) { f.fan_out([&](observer &o) { (o.*edge)(ev.id, ev.node_name, ev.kind); }); });
    }

    void post_rejected(const lifecycle_event &ev)
    {
        m_fanout.post_counted([ev](fanout_type &f) { f.fan_out([&](observer &o) { o.on_peer_rejected(ev.id, ev.node_name, ev.reason); }); });
    }

    void post_disconnected(const lifecycle_event &ev)
    {
        m_fanout.post_counted([ev](fanout_type &f) { f.fan_out([&](observer &o) { o.on_peer_disconnected_with_cause(ev.id, ev.node_name, ev.kind, ev.cause); }); });
    }

    void post_lifecycle_edge(const lifecycle_event &ev)
    {
        switch(ev.edge)
        {
            case lifecycle_edge::connected:
                return post_edge(ev, &observer::on_peer_connected);
            case lifecycle_edge::disconnected:
                return post_disconnected(ev);
            case lifecycle_edge::reconnected:
                return post_edge(ev, &observer::on_peer_reconnected);
            case lifecycle_edge::dead:
                return post_edge(ev, &observer::on_peer_dead);
            case lifecycle_edge::ready:
                return post_edge(ev, &observer::on_peer_ready);
            case lifecycle_edge::rejected:
                return post_rejected(ev);
        }
    }
};

}

#endif
