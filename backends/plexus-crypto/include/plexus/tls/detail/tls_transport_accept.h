#ifndef HPP_GUARD_PLEXUS_TLS_DETAIL_TLS_TRANSPORT_ACCEPT_H
#define HPP_GUARD_PLEXUS_TLS_DETAIL_TLS_TRANSPORT_ACCEPT_H

#include "plexus/tls/detail/tls_context.h"

#include "plexus/tls/tls_channel.h"

#include "plexus/asio/detail/asio_error_map.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"

#include "plexus/io/detail/pending_ops.h"

#include <string>
#include <utility>
#include <system_error>

namespace plexus::tls::detail {

// The connect / handshake-pump + dial-resolution glue for tls_transport: each helper reaches the
// mint/pending-dial/operation-count members through the transport reference. Names carry a tls_
// prefix where a bare name would collide with dtls_transport's glue.

// The handshake succeeded: resolve the channel OUT of the registry and deliver it. Copy ep before
// resolve()/erase (ep is bound to the readiness closure capture the erase destroys). The consumer
// re-wires on_error when it adopts the channel from on_dialed.
template<typename T>
void tls_resolve_dial(T &t, const io::endpoint &ep, tls_channel *raw)
{
    const io::endpoint dialed  = ep;
    const io::dial_token token = t.m_pending.token_of(raw);
    t.m_pending.deliver_or_retire(t.dialed_sink(), t.m_pending.resolve(raw), dialed, token);
}

// A connect, handshake or verify failure: retire the dial in the registry, then report on_dial_failed. A channel
// cancel_dial() or close() already retired may still error, which is not a second failure. Copy ep before fail() erases
// the entry.
template<typename T>
void tls_fail_dial(T &t, const io::endpoint &ep, tls_channel *raw, io::io_error e)
{
    if(!t.m_pending.is_pending(raw))
        return;
    const io::endpoint failed  = ep;
    const io::dial_token token = t.m_pending.token_of(raw);
    t.m_pending.fail(raw);
    t.report_dial_failed(failed, e, token);
}

// Run the client handshake; deliver to on_dialed only on success. The dial's registry entry, made before its connect,
// holds the channel across the handshake; a handshake/verify failure routes through the channel's on_error to
// tls_fail_dial. The readiness closure holds the handshake's operation, so a dial retired before its handshake
// completes ends it when the channel is destroyed.
template<typename T>
void tls_run_handshake(T &t, tls_channel *raw, const io::endpoint &ep)
{
    raw->on_error([&t, ep, raw](io::io_error e) { tls_fail_dial(t, ep, raw, e); });
    auto host = sni_host(ep.address);
    raw->start_client_handshake(host,
                                [&t, ep, raw, handshake = io::detail::op_ticket(t.m_ops)]() mutable
                                {
                                    handshake.end();
                                    tls_resolve_dial(t, ep, raw);
                                });
}

// A dial close() or cancel_dial() already retired is reported by that path, so its own completion stays silent. The
// connect's count ends after the channel's, so a retired channel's notification queues ahead of on_closed.
template<typename T>
void tls_finish_connect(T &t, const io::endpoint &ep, tls_channel *raw, std::error_code ec)
{
    raw->end_op();
    t.m_ops.end();
    if(!t.m_pending.is_pending(raw))
        return;
    if(ec)
        return tls_fail_dial(t, ep, raw, plexus::asio::detail::map_error(ec));
    t.m_mint.apply_no_delay(raw->socket());
    tls_run_handshake(t, raw, ep);
}

}

#endif
