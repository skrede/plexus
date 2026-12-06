#ifndef HPP_GUARD_TESTS_ORACLE_TRANSCRIPT_OBSERVER_H
#define HPP_GUARD_TESTS_ORACLE_TRANSCRIPT_OBSERVER_H

#include "transcript_writer.h"

#include "plexus/node_id.h"

#include "plexus/io/observer.h"

#include "plexus/graph/graph_change.h"

#include "plexus/io/recording/wire_record.h"

#include <string>
#include <cstdint>
#include <functional>
#include <string_view>

namespace oracle {

// Records every edge the engine fans out to one node's observers. message_info's source and reception timestamps
// are wall-clock reads and are left out; the edges are posted, so each line lands in executor-turn order.
class transcript_observer final : public plexus::io::observer
{
public:
    transcript_observer(transcript_writer &out, std::string_view label)
            : m_label(label)
            , m_out(out)
    {
    }

    void on_peer_connected(const plexus::node_id &id, std::string_view, plexus::io::peer_kind kind) override
    {
        peer_edge("connected", id, kind);
    }

    void on_peer_disconnected_with_cause(const plexus::node_id &id, std::string_view, plexus::io::peer_kind kind, plexus::io::disconnect_cause cause) override
    {
        m_out.get().line(m_label, " peer disconnected ", m_out.get().id(id), " kind=", kind, " cause=", cause);
    }

    void on_peer_reconnected(const plexus::node_id &id, std::string_view, plexus::io::peer_kind kind) override
    {
        peer_edge("reconnected", id, kind);
    }

    void on_peer_dead(const plexus::node_id &id, std::string_view, plexus::io::peer_kind kind) override
    {
        peer_edge("dead", id, kind);
    }

    void on_peer_ready(const plexus::node_id &id, std::string_view, plexus::io::peer_kind kind) override
    {
        peer_edge("ready", id, kind);
    }

    void on_peer_rejected(const plexus::node_id &id, std::string_view, plexus::io::handshake_outcome outcome) override
    {
        m_out.get().line(m_label, " peer rejected ", m_out.get().id(id), " outcome=", outcome);
    }

    void on_peer_liveliness(const plexus::io::peer_liveliness_event &ev) override
    {
        m_out.get().line(m_label, " liveliness ", m_out.get().id(ev.id), " verdict=", ev.verdict, " signal=", ev.contributing);
    }

    void on_drop(const plexus::io::detail::drop_event &ev) override
    {
        m_out.get().line(m_label, " drop cause=", ev.cause, " band=", ev.band, " topic=", ev.topic_hash, " peer=", m_out.get().id(ev.peer), " count=", ev.count);
    }

    void on_security(const plexus::io::security_event &ev) override
    {
        m_out.get().line(m_label, " security kind=", ev.kind, " peer=", m_out.get().id(ev.peer), " cause=", ev.cause);
    }

    void on_message_published(std::string_view fqn, const plexus::io::message_view &v) override
    {
        m_out.get().line(m_label, " published ", fqn, " ", hex(v));
    }

    void on_message_delivered(std::string_view fqn, const plexus::io::message_info &info, const plexus::io::message_view &v) override
    {
        const std::string source = info.source_identity ? m_out.get().id(info.source_identity->node_id()) : std::string{"-"};
        m_out.get().line(m_label, " delivered ", fqn, " seq=", info.publication_sequence, " src=", source, " intra=", info.from_intra_process, " ", hex(v));
    }

    void on_rpc_call(std::string_view fqn, const plexus::io::rpc_view &v) override
    {
        m_out.get().line(m_label, " rpc call ", fqn, " corr=", v.correlation_id, " ", hex(v.param));
    }

    void on_rpc_serve(std::string_view fqn, const plexus::io::rpc_view &v) override
    {
        m_out.get().line(m_label, " rpc serve ", fqn, " corr=", v.correlation_id, " ", hex(v.param));
    }

    void on_rpc_reply(std::string_view fqn, const plexus::io::rpc_reply_view &v) override
    {
        m_out.get().line(m_label, " rpc reply ", fqn, " corr=", v.correlation_id, " status=", v.status, " ", hex(v.value));
    }

    void on_qos_change(const plexus::io::qos_change_event &ev) override
    {
        m_out.get().line(m_label, " qos edge=", ev.edge, " topic=", ev.topic_hash, " peer=", m_out.get().id(ev.peer), " verdict=", ev.verdict);
    }

    void on_participant(const plexus::io::participant_event &ev) override
    {
        m_out.get().line(m_label, " participant edge=", ev.edge, " self=", m_out.get().id(ev.self));
    }

    void on_endpoint(std::string_view fqn, const plexus::io::endpoint_event &ev) override
    {
        m_out.get().line(m_label, " endpoint ", fqn, " edge=", ev.edge, " topic=", ev.topic_hash, " type=", ev.type_id.value_or(0), " name=", ev.type_name);
    }

    void on_graph_changed(std::uint64_t generation) override
    {
        m_out.get().line(m_label, " graph generation=", generation);
    }

    void on_graph_delta(const plexus::graph::graph_change &change) override
    {
        m_out.get().line(m_label, " graph delta ", m_out.get().id(change.who), " kind=", change.kind);
    }

    void on_wire(const plexus::io::recording::wire_record &rec) override
    {
        m_out.get().line(m_label, " wire dir=", rec.dir, " seq=", rec.seq, " peer=", m_out.get().id(rec.peer), " ", m_out.get().masked_frame(rec.bytes));
    }

    bool observes_data_path() const override
    {
        return true;
    }

    bool observes_liveliness() const override
    {
        return true;
    }

    bool observes_graph() const override
    {
        return true;
    }

private:
    std::string m_label;
    std::reference_wrapper<transcript_writer> m_out;

    void peer_edge(std::string_view edge, const plexus::node_id &id, plexus::io::peer_kind kind)
    {
        m_out.get().line(m_label, " peer ", edge, " ", m_out.get().id(id), " kind=", kind);
    }
};

}

#endif
