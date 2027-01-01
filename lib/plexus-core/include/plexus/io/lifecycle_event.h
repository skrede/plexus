#ifndef HPP_GUARD_PLEXUS_IO_LIFECYCLE_EVENT_H
#define HPP_GUARD_PLEXUS_IO_LIFECYCLE_EVENT_H

#include "plexus/io/io_error.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/disconnect_cause.h"

#include "plexus/node_id.h"

#include <string>
#include <cstdint>
#include <optional>

namespace plexus::io {

enum class lifecycle_edge : std::uint8_t
{
    connected,
    disconnected,
    reconnected,
    dead,
    ready,
    rejected
};

// node_name is OWNED (not a view into session state): the engine delivers every edge
// on a POSTED turn that outlives the fire-site's stack frame.
struct lifecycle_event
{
    lifecycle_edge edge;
    node_id id;
    std::string node_name;
    peer_kind kind;
    handshake_outcome reason; // meaningful only on the rejected edge
    disconnect_cause cause;   // meaningful only on the disconnected edge
    // Set only with the cause transport_error.
    std::optional<io_error> error = std::nullopt;
};

}

namespace plexus::io::detail {

inline bool is_misidentified_dial(const lifecycle_event &ev) noexcept
{
    return ev.edge == lifecycle_edge::rejected && ev.reason == handshake_outcome::reject_identity && ev.kind == peer_kind::dialed;
}

// A dial's rejected edge carries no refusal reason only when its handshake window expired.
inline bool is_expired_dial(const lifecycle_event &ev) noexcept
{
    return ev.edge == lifecycle_edge::rejected && ev.reason == handshake_outcome::none && ev.kind == peer_kind::dialed;
}

}

#endif
