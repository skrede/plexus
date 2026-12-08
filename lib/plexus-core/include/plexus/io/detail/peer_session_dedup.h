#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_DEDUP_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_DEDUP_H

#include "plexus/io/detail/warn_line.h"
#include "plexus/io/detail/handshake_resolve.h"

#include "plexus/io/peer_kind.h"
#include "plexus/io/remembered_demand.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/log/logger.h"

#include "plexus/node_id.h"

#include <string>
#include <vector>

namespace plexus::io::detail {

inline peer_kind kept_kind(const node_id &self_id, const node_id &proven) noexcept
{
    return arbitrate_dedup(self_id, proven) == dedup_decision::keep_outbound ? peer_kind::dialed : peer_kind::accepted;
}

inline void warn_resolution(log::logger &logger, const node_id &proven, peer_kind kept, bool crossed)
{
    warn_line line;
    line.append(crossed ? "plexus: crossed dial with " : "plexus: duplicate session with ");
    line.append_id(proven);
    line.append(crossed ? ", kept the " : ", kept the newer ");
    line.append(kept == peer_kind::dialed ? "dialed session" : "accepted session");
    logger.warn(line.view());
}

// The demand is copied out first: re-remembering it may grow the container it is read from. A name only the loser
// carried is forgotten, so no later session under it replays demand the survivor already serves.
template<typename Build>
void fold_demand(Build &build, const std::string &from, const std::string &to)
{
    const std::vector<remembered_demand> demands = build.messages.remembered_topics(from);
    for(const remembered_demand &d : demands)
    {
        build.messages.remember_demand(to, d.fqn, d.qos, d.type_id, d.type_name);
        if(from != to)
            build.messages.forget_remembered_demand(from, d.fqn);
    }
}

}

#endif
