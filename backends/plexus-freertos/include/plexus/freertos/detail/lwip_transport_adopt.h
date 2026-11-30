#ifndef HPP_GUARD_PLEXUS_FREERTOS_DETAIL_LWIP_TRANSPORT_ADOPT_H
#define HPP_GUARD_PLEXUS_FREERTOS_DETAIL_LWIP_TRANSPORT_ADOPT_H

#include "plexus/freertos/detail/freertos_host_shim.h"

#include "plexus/freertos/lwip_rx_task.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include <memory>
#include <utility>
#include <optional>

namespace plexus::freertos::detail {

// The view-invalidation hook is armed before the channel is handed out, so no window exists where the engine owns
// the channel but its poll view is uninstrumented. It rides the channel's shutdown hook, synchronously at close,
// because on_closed belongs to the owner, which retires the channel through it. Under the receive-task policy a
// receive timeout the socket rejects or a task that cannot be created yields no channel, and the socket closes.
template<typename Transport, typename Socket>
std::unique_ptr<typename Transport::channel_type> adopt(Transport &t, Socket socket, const plexus::io::endpoint &ep)
{
    using channel_type = typename Transport::channel_type;
    if(t.m_rx_task)
    {
        socket.set_blocking(true);
        if(!socket.set_receive_timeout(t.m_rx_task->recv_timeout))
            return nullptr;
    }
    auto ch = std::make_unique<channel_type>(std::move(socket), t.m_executor, ep, t.m_channel_settings.read_buffer, t.m_channel_settings.max_message,
                                             t.m_channel_settings.reassembly_budget, t.m_channel_settings.egress_cap, t.m_channel_settings.congestion);
    if(t.m_rx_task && spawn_lwip_rx_task(*ch, t.m_executor, *t.m_rx_task) != pdTRUE)
        return nullptr;
    channel_type *view = ch.get();
    t.m_views.add(view);
    ch->on_shutdown([&views = t.m_views, view] { views.remove(view); });
    return ch;
}

// Mint an accepted channel and hand ownership to the engine through on_accepted — refused (the socket dropped, the
// set never grows) when the cap is reached, the bound enforced by construction, or when adopt cannot set it up.
template<typename Transport>
void accept_pending(Transport &t)
{
    auto socket = t.m_acceptor.accept_one();
    if(!socket)
        return;
    if(t.m_views.full() || !t.m_on_accepted_cb)
        return;
    if(auto ch = detail::adopt(t, std::move(*socket), plexus::io::endpoint{"tcp", {}}))
        t.m_on_accepted_cb(std::move(ch));
}

// The set can still fill while a connect is pending (an accept can fill it). A dialed channel past a full set
// would never be polled, so the dial fails and its socket closes, as it does when adopt cannot set the channel up.
template<typename Transport, typename Socket>
void deliver_dialed(Transport &t, Socket socket, const plexus::io::endpoint &ep)
{
    if(t.m_views.full())
        return t.m_dialer.report(ep, plexus::io::io_error::would_block);
    if(!t.m_on_dialed_cb)
        return;
    auto ch = detail::adopt(t, std::move(socket), ep);
    if(!ch)
        return t.m_dialer.report(ep, plexus::io::io_error::unknown);
    t.m_on_dialed_cb(std::move(ch), ep);
}

}

#endif
