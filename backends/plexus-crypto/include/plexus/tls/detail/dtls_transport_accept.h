#ifndef HPP_GUARD_PLEXUS_TLS_DETAIL_DTLS_TRANSPORT_ACCEPT_H
#define HPP_GUARD_PLEXUS_TLS_DETAIL_DTLS_TRANSPORT_ACCEPT_H

#include "plexus/tls/dtls_channel.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/locality.h"

#include "plexus/io/detail/drop_event.h"

#include <asio/ip/udp.hpp>

#include <span>
#include <memory>
#include <vector>
#include <cstddef>
#include <utility>

namespace plexus::tls::detail {

template<typename T>
void report_dial_fail(T &t, const io::endpoint &ep, io::io_error e)
{
    if(t.m_on_dial_failed_cb)
        t.m_on_dial_failed_cb(ep, e);
}

template<typename T>
void report_error(T &t, io::io_error e)
{
    if(t.m_on_error_cb)
        t.m_on_error_cb(e);
}

template<typename T>
void ensure_bound(T &t, const ::asio::ip::udp &proto)
{
    if(!t.m_server.is_open())
        t.m_server.start(typename T::endpoint_type(proto, 0));
}

// The borrow-vs-own teardown seam: the demux keeps a non-owning ref, so the channel's dtor drops
// it (identity-guarded so a same-endpoint re-dial is untouched).
template<typename T>
void wire_teardown(T &t, dtls_channel &ch, const typename T::endpoint_type &key)
{
    ch.on_teardown([&t, key, raw = &ch] { t.m_demux.erase_if_matches(key, raw); });
}

// An accepted server channel completed its mutual handshake: hand it to on_accepted while the
// demux raw ref keeps routing inbound to it.
template<typename T>
void resolve_accept(T &t, dtls_channel *raw)
{
    t.m_accept_deadline.disarm(raw);
    t.m_registry.deliver_or_retire(t.m_on_accepted_cb, t.m_registry.adopt_accepted(raw));
}

// An accept-side handshake that failed or missed its window: drop it fail-closed (the source never
// proved a pinned identity). Detach the demux ref now and retire the channel, which keeps it alive
// under raw's own drain stack when the failure fired there.
template<typename T>
void drop_accept(T &t, dtls_channel *raw)
{
    t.m_accept_deadline.disarm(raw);
    t.m_demux.erase(raw->dest());
    t.m_registry.fail_accepted(raw);
}

// A never-seen source is answered by the stateless cookie gate, and only one that echoes a valid cookie gets a channel,
// which continues the verified handshake on the gate's SSL and is dropped when it misses the handshake window.
template<typename T>
void accept_new_peer(T &t, const typename T::endpoint_type &from, std::span<const std::byte> bytes)
{
    std::vector<std::byte> reply;
    auto admitted = t.m_cookie_gate.admit(from, bytes, reply);
    if(!reply.empty())
        t.m_server.send_to(std::span<const std::byte>{reply}, from);
    if(!admitted)
        return;
    auto ch   = std::make_unique<dtls_channel>(t.m_io, t.m_server, from, t.m_cred, t.m_cookie, std::move(*admitted), t.m_max_payload, dtls_channel::default_record_mtu,
                                               t.m_max_message_bytes, t.m_reassembly_budget, dtls_channel::reassembler_type::config{}.per_message_timeout, t.m_retransmit_ceiling);
    auto *raw = ch.get();
    if(!t.m_demux.insert(from, raw))
    {
        if(t.m_on_drop_cb)
            t.m_on_drop_cb(io::detail::drop_event{.cause = io::detail::drop_cause::demux_refused, .transport = io::locality::remote});
        return;
    }
    wire_teardown(t, *raw, from);
    t.m_registry.insert_accepted(raw, std::move(ch));
    t.m_accept_deadline.arm(raw, t.m_handshake_timeout, [&t, raw] { drop_accept(t, raw); });
    raw->on_external_complete([&t, raw] { resolve_accept(t, raw); });
    raw->on_error([&t, raw](io::io_error) { drop_accept(t, raw); });
    raw->start_handshake();
}

template<typename T>
void on_datagram(T &t, const typename T::endpoint_type &from, std::span<const std::byte> bytes)
{
    if(auto *ch = t.m_demux.lookup(from))
        return ch->deliver_inbound(bytes);
    accept_new_peer(t, from, bytes);
}

// COPY ep before resolve erases the entry (ep is bound to the pending entry's closure capture; the
// erase destroys it — re-emitting the freed reference is a use-after-free).
template<typename T>
void resolve_dial(T &t, const io::endpoint &ep, dtls_channel *raw)
{
    const io::endpoint dialed = ep;
    t.m_registry.deliver_or_retire(t.m_on_dialed_cb, t.m_registry.resolve(raw), dialed);
}

// COPY ep AND erase the demux ref before fail() erases the entry (fail() fired from inside raw's own
// drain stack, so the registry retires the channel rather than destroying it). Thread the channel's
// actual error through so the consumer can distinguish "peer never answered" from "peer presented an
// unpinned cert".
template<typename T>
void fail_dial(T &t, const io::endpoint &ep, dtls_channel *raw, io::io_error e)
{
    const io::endpoint failed = ep;
    t.m_demux.erase(raw->dest());
    t.m_registry.fail(raw);
    report_dial_fail(t, failed, e);
}

}

#endif
