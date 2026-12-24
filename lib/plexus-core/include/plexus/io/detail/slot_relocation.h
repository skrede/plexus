#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_RELOCATION_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_RELOCATION_H

#include "plexus/io/detail/slot_state.h"
#include "plexus/io/detail/peer_session_claim.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/session_build_context.h"

#include "plexus/node_id.h"

#include <string>
#include <utility>
#include <optional>

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class session_slot;

template<typename Policy, typename Transport, typename Clock>
class slot_table;

// The newest address a card gave a dialed peer while its slot was still using another. Once that session or dial has
// ended, the slot leaves service and a fresh one under the same key dials the address, as a card for an idle slot does.
template<typename Policy, typename Transport, typename Clock>
class slot_relocation
{
    using slot_type  = session_slot<Policy, Transport, Clock>;
    using table_type = slot_table<Policy, Transport, Clock>;

public:
    slot_relocation(slot_type &slot, table_type &table, session_build_context<Policy> &build, slot_state<Policy, Transport, Clock> &state)
            : m_slot(slot)
            , m_table(table)
            , m_address()
            , m_build(build)
            , m_state(state)
    {
    }

    slot_relocation(const slot_relocation &)            = delete;
    slot_relocation &operator=(const slot_relocation &) = delete;

    // A driver denied by a forget, a hang-up or a close dials nothing, the new address included.
    bool pending() const noexcept
    {
        return m_address && !m_state.driver.redial_denied();
    }

    // An accepted slot has no address of its own, so no card moves it.
    void note(const endpoint &ep)
    {
        if(ep == m_state.record.dial_endpoint || m_state.record.dial_endpoint == endpoint{})
            m_address.reset();
        else
            m_address = ep;
    }

    // Returns whether the slot has left service. A refused address is kept and tried again when the next session or dial
    // ends. An accepted session that takes over the vacated key needs no dial.
    bool follow()
    {
        if(!pending())
            return false;
        const node_id id = m_state.record.peer_id;
        if(m_table.endpoint_claimed(id, *m_address))
        {
            warn_endpoint_claimed(m_build.logger);
            return false;
        }
        const endpoint ep      = *std::exchange(m_address, std::nullopt);
        const std::string name = m_state.record.node_name;
        m_table.leave_service(m_slot);
        if(m_table.slots().contains(id))
            return true;
        m_table.emplace_dialed(id, ep, name);
        m_table.slots().at(id)->driver().start();
        return true;
    }

    bool follow_when_free()
    {
        return !m_state.in_use() && follow();
    }

    // Posted, because the session or the dial may end inside a walk of the slots. on_stayed runs if the slot stays in service.
    template<typename OnStayed>
    void post_follow(OnStayed on_stayed)
    {
        m_state.posts.begin();
        Policy::post(m_build.executor,
                     [this, on_stayed = std::move(on_stayed)]
                     {
                         m_state.posts.end();
                         if(!follow_when_free())
                             on_stayed();
                     });
    }

private:
    slot_type &m_slot;
    table_type &m_table;
    std::optional<endpoint> m_address;
    session_build_context<Policy> &m_build;
    slot_state<Policy, Transport, Clock> &m_state;
};

}

#endif
