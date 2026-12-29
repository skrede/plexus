#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_STATE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_STATE_H

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/channel_graveyard.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/peer_session.h"
#include "plexus/io/session_build_context.h"

#include "plexus/node_id.h"

#include <memory>
#include <string>
#include <cstdint>
#include <optional>

namespace plexus::io::detail {

// The member order encodes the destruction discipline: session is destroyed first, so the record (whose channel/epoch
// it borrows), the retired cell and the driver outlive every incarnation. A rebuild waits in parked until the old
// session's waits have completed and retired is empty. posts counts the resumes queued against the slot, so an erase
// waits until none is queued. The slot's behavior owners, which the closures installed here capture, are destroyed before
// this state, so no member may invoke one of those from its destructor. A channel's destructor may run the hook its
// transport installed to hear of its end: it reaches only the transport, which outlives the slot.
template<typename Policy, typename Transport, typename Clock>
struct slot_state
{
    using channel_type = typename Policy::byte_channel_type;

    slot_state(Transport &transport, session_build_context<Policy> &build, const node_id &id, const endpoint &ep, const std::string &node_name, std::uint32_t serial)
            : record()
            , retired()
            , driver(transport, build.executor, build.redial, ep, build.redial_seed, build.dial_timeout, serial)
            , posts()
            , parked()
            , session()
    {
        record.peer_id       = id;
        record.node_name     = node_name;
        record.dial_endpoint = ep;
    }

    // A slot whose driver is closed and which holds no complete session serves nobody; it only waits for its erase.
    bool out_of_service()
    {
        return driver.pending().closing() && !(session && session->status().is_complete());
    }

    bool in_use()
    {
        return driver.dialing() || (session && !session->pending().closing());
    }

    // A slot in service with nothing pending reaches its peer again only when a reach restarts it, so an accepted
    // session from that peer takes its key.
    bool idle()
    {
        auto &ops = driver.pending();
        return !ops.closing() && ops.count() == 0 && !in_use();
    }

    peer_context<Policy> record;
    channel_graveyard<channel_type, 1> retired;
    reconnect<Policy, Transport, Clock> driver;
    pending_ops posts;
    std::unique_ptr<channel_type> parked;
    std::optional<peer_session<Policy>> session;
};

}

#endif
