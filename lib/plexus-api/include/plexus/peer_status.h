#ifndef HPP_GUARD_PLEXUS_PEER_STATUS_H
#define HPP_GUARD_PLEXUS_PEER_STATUS_H

#include "plexus/node_id.h"

#include <cstdint>

namespace plexus {

// One peer the node knows of and the state of its session slot. Fields are only ever appended, so a designated
// initializer written against an older layout keeps compiling.
struct peer_status
{
    plexus::node_id id;
    // The handshake completed and the session is in service.
    bool connected;
    // A session exists, completed or still handshaking.
    bool has_session;
    // The slot gave up redialing.
    bool dead;
    std::uint32_t attempt_count;
};

}

#endif
