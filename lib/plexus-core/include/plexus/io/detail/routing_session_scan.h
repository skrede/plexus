#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_SESSION_SCAN_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_ROUTING_SESSION_SCAN_H

#include "plexus/node_id.h"

#include <string_view>

namespace plexus::io::detail {

// A peer that both dials and accepts holds two sessions under two slot keys but one proven
// identity, and the table is keyed by that identity.
template<typename Registry>
bool any_session_for(Registry &registry, const node_id &proven)
{
    bool found = false;
    registry.for_each_connected([&](const node_id &, typename Registry::session_type &s) { found = found || s.peer_identity() == proven; });
    return found;
}

// A live session for a PROVEN identity — an accepted session's slot key is provisional, so the table
// is scanned by handshake-proven identity, mirroring relay_role::broadcast's loop guard.
template<typename Registry>
typename Registry::session_type *session_by_identity(Registry &registry, const node_id &proven)
{
    typename Registry::session_type *found = nullptr;
    registry.for_each_connected(
            [&](const node_id &, typename Registry::session_type &s)
            {
                if(s.peer_identity() == proven)
                    found = &s;
            });
    return found;
}

// An accepted survivor waits under a provisional key while a dialed slot still in service holds its identity's key.
template<typename Engine>
typename Engine::session_type *live_session_for(Engine &e, const node_id &id)
{
    typename Engine::session_type *s = e.registry().session_for(id);
    return s != nullptr && s->is_complete() ? s : session_by_identity(e.registry(), id);
}

// Matched by label, not key: an accepted survivor waiting under a provisional key carries its label.
template<typename Registry>
bool carries_label(Registry &registry, std::string_view node_name)
{
    bool found = false;
    registry.for_each_connected([&](const node_id &, typename Registry::session_type &s) { found = found || s.msg_peer().node_name == node_name; });
    return found;
}

}

#endif
