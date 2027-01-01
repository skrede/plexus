#ifndef HPP_GUARD_PLEXUS_IO_OBSERVER_H
#define HPP_GUARD_PLEXUS_IO_OBSERVER_H

#include "plexus/io/peer_kind.h"
#include "plexus/io/message_info.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/peer_liveliness_event.h"

#include "plexus/node_id.h"

#include "plexus/graph/graph_change.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/io/recording/wire_record.h"

#include <string_view>

namespace plexus::io {

// Every edge fans out POSTED on the Policy executor over a snapshot, NEVER synchronously from the
// fire-site: an untrusted UDP flood drives the receive-side drop sites, and an inline per-packet
// edge would amplify the flood into a synchronous-callback DoS.
class observer
{
public:
    virtual ~observer() = default;

    // The engine reports every lifecycle edge only through this entry, so an observer that overrides it gets the calls
    // below only by forwarding here.
    virtual void on_peer_lifecycle(const lifecycle_event &ev)
    {
        switch(ev.edge)
        {
            case lifecycle_edge::connected:
                return on_peer_connected(ev.id, ev.node_name, ev.kind);
            case lifecycle_edge::disconnected:
                return on_peer_disconnected_with_cause(ev.id, ev.node_name, ev.kind, ev.cause);
            case lifecycle_edge::reconnected:
                return on_peer_reconnected(ev.id, ev.node_name, ev.kind);
            case lifecycle_edge::dead:
                return on_peer_dead(ev.id, ev.node_name, ev.kind);
            case lifecycle_edge::ready:
                return on_peer_ready(ev.id, ev.node_name, ev.kind);
            case lifecycle_edge::rejected:
                return on_peer_rejected(ev.id, ev.node_name, ev.reason);
        }
    }

    virtual void on_peer_connected(const node_id &, std::string_view, peer_kind)
    {
    }

    virtual void on_peer_disconnected(const node_id &, std::string_view, peer_kind)
    {
    }

    // Forwards to the form without a cause, so an observer overriding either one sees a disconnect once.
    virtual void on_peer_disconnected_with_cause(const node_id &id, std::string_view node_name, peer_kind kind, disconnect_cause)
    {
        on_peer_disconnected(id, node_name, kind);
    }

    virtual void on_peer_reconnected(const node_id &, std::string_view, peer_kind)
    {
    }

    virtual void on_peer_dead(const node_id &, std::string_view, peer_kind)
    {
    }

    virtual void on_peer_ready(const node_id &, std::string_view, peer_kind)
    {
    }

    virtual void on_peer_rejected(const node_id &, std::string_view, handshake_outcome)
    {
    }

    virtual void on_peer_liveliness(const peer_liveliness_event &)
    {
    }

    virtual void on_drop(const io::detail::drop_event &)
    {
    }

    virtual void on_security(const security_event &)
    {
    }

    virtual void on_message_published(std::string_view, const message_view &)
    {
    }

    virtual void on_message_delivered(std::string_view, const message_info &, const message_view &)
    {
    }

    virtual void on_rpc_call(std::string_view, const rpc_view &)
    {
    }

    virtual void on_rpc_serve(std::string_view, const rpc_view &)
    {
    }

    virtual void on_rpc_reply(std::string_view, const rpc_reply_view &)
    {
    }

    virtual void on_qos_change(const qos_change_event &)
    {
    }

    virtual void on_participant(const participant_event &)
    {
    }

    virtual void on_endpoint(std::string_view, const endpoint_event &)
    {
    }

    // The coarse graph-change edge: a real add/remove anywhere in the participant/topic graph
    // coalesces to one posted wakeup carrying the FINAL monotonic generation, so a consumer dedupes
    // on it and re-snapshots participants()/topics() only when the generation advanced.
    virtual void on_graph_changed(std::uint64_t /*generation*/)
    {
    }

    // The host {who, kind} delta, drained after the coarse wakeup and delivered only while this
    // observer declares observes_graph(). The bounded profile substitutes a no-op log, so the edge
    // never fires there.
    virtual void on_graph_delta(const graph::graph_change &)
    {
    }

    // Gated STRUCTURALLY, not by observes_data_path: a node that did not compose the
    // recording_channel decorator never produces a captured frame, so the edge never fires.
    virtual void on_wire(const recording::wire_record &)
    {
    }

    // The data-path opt-in: the engine fans the message/rpc/qos taps only while at least one
    // registered observer declares interest here, so a lifecycle-only observer pays nothing.
    virtual bool observes_data_path() const
    {
        return false;
    }

    // The fused-verdict opt-in: the arbiter emits the peer-liveliness edge only while a registered
    // observer declares interest here, so the goodbye + TTL floor path stays byte-identical when
    // unsubscribed.
    virtual bool observes_liveliness() const
    {
        return false;
    }

    // The graph-payload opt-in: a fixed instance property the engine reads once at registration to
    // gate the {who, kind} edge-log; the coarse on_graph_changed edge fires regardless.
    virtual bool observes_graph() const
    {
        return false;
    }
};

}

#endif
