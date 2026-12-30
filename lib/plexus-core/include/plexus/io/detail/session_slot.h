#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_SLOT_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_SLOT_H

#include "plexus/io/detail/slot_cycle.h"
#include "plexus/io/detail/slot_state.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/slot_redial.h"
#include "plexus/io/detail/slot_wiring.h"
#include "plexus/io/detail/slot_reclaim.h"
#include "plexus/io/detail/slot_identity.h"
#include "plexus/io/detail/slot_relocation.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/peer_context.h"
#include "plexus/io/peer_session.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/session_build_context.h"

#include "plexus/node_id.h"

#include <memory>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <type_traits>

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class slot_table;

inline node_id inbound_slot_id(std::uint64_t n)
{
    node_id id{};
    for(std::size_t i = 0; i < 8; ++i)
        id[15 - i] = std::byte{static_cast<std::uint8_t>(n >> (8 * i))};
    return id;
}

template<typename Policy, typename Transport, typename Clock>
class session_slot
{
    using channel_type = typename Policy::byte_channel_type;
    using table_type   = slot_table<Policy, Transport, Clock>;

public:
    session_slot(table_type &table, Transport &transport, session_build_context<Policy> &build, const node_id &id, const endpoint &ep, const std::string &node_name,
                 std::uint32_t serial)
            : m_state(transport, build, id, ep, node_name, serial)
            , m_relocation(*this, table, build, m_state)
            , m_identity(*this, table, build, m_state, m_relocation)
            , m_redial(m_state, m_identity, m_relocation, build)
            , m_wiring(m_state, m_redial, m_identity, build)
            , m_cycle(m_state, m_wiring, m_relocation, table, build)
            , m_reclaim(*this, table, build, m_state, m_cycle)
    {
    }

    session_slot(const session_slot &)            = delete;
    session_slot &operator=(const session_slot &) = delete;

    peer_context<Policy> &record() noexcept
    {
        return m_state.record;
    }

    const peer_context<Policy> &record() const noexcept
    {
        return m_state.record;
    }

    std::optional<peer_session<Policy>> &session() noexcept
    {
        return m_state.session;
    }

    const std::optional<peer_session<Policy>> &session() const noexcept
    {
        return m_state.session;
    }

    reconnect<Policy, Transport, Clock> &driver() noexcept
    {
        return m_state.driver;
    }

    void wire_driver()
    {
        m_redial.wire_redial();
        m_redial.wire_dead();
    }

    // A session that has dropped and only waits for its redial makes way at once.
    void note_card(const endpoint &ep)
    {
        m_relocation.note(ep);
        m_state.driver.lift_surrender();
        m_redial.end_dropped();
    }

    void note_dial_failed(io_error e, dial_token token)
    {
        m_redial.note_dial_failed(e, token);
    }

    void deny_redial()
    {
        m_redial.deny_redial();
        m_cycle.drop_parked();
    }

    void rebuild(std::unique_ptr<channel_type> channel, bool inbound)
    {
        m_cycle.rebuild(std::move(channel), inbound);
    }

    template<typename PreBuild>
    node_id accept(std::unique_ptr<channel_type> channel, PreBuild &&pre_build)
    {
        if constexpr(!std::is_null_pointer_v<std::decay_t<PreBuild>>)
            pre_build(*channel, m_state.record.peer_id);
        m_cycle.rebuild(std::move(channel), true);
        m_reclaim.reclaim();
        return m_state.record.peer_id;
    }

    void hang_up()
    {
        m_state.driver.deny_redial();
        m_cycle.drop_parked();
        m_cycle.withdraw();
    }

    void tear_down_stale(disconnect_cause cause)
    {
        m_identity.tear_down_stale(cause);
    }

    void rename(const node_id &id)
    {
        m_identity.rename(id);
    }

    bool out_of_service()
    {
        return m_state.out_of_service();
    }

    bool idle()
    {
        return m_state.idle();
    }

    bool relocating() const noexcept
    {
        return m_relocation.pending();
    }

    bool holds_nothing() const
    {
        return m_reclaim.holds_nothing();
    }

    void reclaim()
    {
        m_reclaim.reclaim();
    }

    void drain_into(pending_ops &owner)
    {
        m_reclaim.drain_into(owner);
    }

private:
    slot_state<Policy, Transport, Clock> m_state;
    slot_relocation<Policy, Transport, Clock> m_relocation;
    slot_identity<Policy, Transport, Clock> m_identity;
    slot_redial<Policy, Transport, Clock> m_redial;
    slot_wiring<Policy, Transport, Clock> m_wiring;
    slot_cycle<Policy, Transport, Clock> m_cycle;
    slot_reclaim<Policy, Transport, Clock> m_reclaim;
};

}

#endif
