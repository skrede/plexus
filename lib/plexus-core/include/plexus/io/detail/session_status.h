#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_STATUS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_STATUS_H

#include "plexus/io/detail/handshake_driver.h"
#include "plexus/io/detail/inbound_delivery.h"
#include "plexus/io/detail/session_lifecycle.h"

#include "plexus/io/peer_context.h"
#include "plexus/io/session_state.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/procedure_forwarder.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include <cstdint>

namespace plexus::io::detail {

template<typename Policy>
class session_status
{
public:
    session_status(const session_lifecycle<Policy> &lifecycle, const handshake_driver<Policy> &handshake, const inbound_delivery<Policy> &delivery,
                   const peer_context<Policy> &ctx) noexcept
            : m_lifecycle(lifecycle)
            , m_handshake(handshake)
            , m_delivery(delivery)
            , m_ctx(ctx)
    {
    }

    bool is_complete() const noexcept
    {
        return is_established(m_lifecycle.state);
    }

    // The identity the peer proved in the handshake. It differs from the slot's key on a dial by
    // endpoint, and on an accepted session until that session is filed under this identity.
    const node_id &peer_identity() const noexcept
    {
        return m_handshake.peer_identity();
    }

    bool same_host() const noexcept
    {
        return m_ctx.same_host;
    }

    std::uint64_t session_id() const noexcept
    {
        return m_lifecycle.session_id;
    }

    std::uint64_t peer_session_id() const noexcept
    {
        return m_lifecycle.peer_session_id;
    }

    const typename message_forwarder<Policy>::peer &msg_peer() const noexcept
    {
        return m_delivery.msg_peer();
    }

    const typename procedure_forwarder<Policy>::peer &rpc_peer() const noexcept
    {
        return m_delivery.rpc_peer();
    }

private:
    const session_lifecycle<Policy> &m_lifecycle;
    const handshake_driver<Policy> &m_handshake;
    const inbound_delivery<Policy> &m_delivery;
    const peer_context<Policy> &m_ctx;
};

}

#endif
