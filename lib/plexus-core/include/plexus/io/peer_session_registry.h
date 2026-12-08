#ifndef HPP_GUARD_PLEXUS_IO_PEER_SESSION_REGISTRY_H
#define HPP_GUARD_PLEXUS_IO_PEER_SESSION_REGISTRY_H

#include "plexus/io/endpoint.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/peer_session.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/session_build_context.h"

#include "plexus/io/detail/slot_table.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/peer_session_claim.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include "plexus/log/logger.h"

#include <chrono>
#include <memory>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io {

template<typename Policy, typename Transport, typename Clock = std::chrono::steady_clock>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
class peer_session_registry
{
    using table_type = detail::slot_table<Policy, Transport, Clock>;

public:
    using session_type = peer_session<Policy>;
    using driver_type  = reconnect<Policy, Transport, Clock>;
    using channel_type = typename Policy::byte_channel_type;

    peer_session_registry(Transport &transport, session_build_context<Policy> &build)
            : m_reclaims()
            , m_build(build)
            , m_table(transport, build, m_reclaims)
            , m_slots(m_table.slots())
    {
    }

    // Returns whether a slot for id exists after the call: false when the endpoint is already claimed
    // by another peer (no slot is created), so callers must not reach for the driver in that case.
    // A torn-down accepted slot still filed under id is moved aside first, since it will never dial; an idle dialed slot
    // whose card now names another endpoint leaves service the way a superseded slot does.
    bool ensure_slot(const node_id &id, const endpoint &ep, const std::string &node_name)
    {
        auto held        = m_slots.find(id);
        const bool stale = held != m_slots.end() && detail::stale_dial_target(*held->second, ep);
        if(held != m_slots.end() && (m_reclaims.closing() || !(stale || held->second->out_of_service())))
            return true;
        if(m_table.endpoint_claimed(id, ep))
        {
            m_build.logger.warn("plexus: dial endpoint already claimed by another peer — slot not created");
            return false;
        }
        if(held != m_slots.end() && stale)
            m_table.leave_service(*held->second);
        else if(held != m_slots.end())
            m_table.vacate(*held->second);
        m_table.emplace_dialed(id, ep, node_name);
        return true;
    }

    void build_session_for_endpoint(const endpoint &ep, std::unique_ptr<channel_type> channel)
    {
        auto it = detail::attributed_slot(m_slots, ep);
        if(it == m_slots.end())
            return m_table.retire_unclaimed(std::move(channel));
        it->second->rebuild(std::move(channel), false);
    }

    // Awareness for id was withdrawn: cancel an armed backoff and refuse a redial for its slot, so
    // a forget cannot be undone by a reconnect the peer's own teardown had already armed.
    void deny_redial(const node_id &id)
    {
        auto it = m_slots.find(id);
        if(it != m_slots.end())
            it->second->deny_redial();
    }

    template<typename PreBuild = std::nullptr_t>
    node_id accept_session(std::unique_ptr<channel_type> channel, PreBuild &&pre_build = nullptr)
    {
        return m_table.emplace_inbound().accept(std::move(channel), std::forward<PreBuild>(pre_build));
    }

    std::optional<node_id> id_for_endpoint(const endpoint &ep) const
    {
        auto it = detail::attributed_slot(m_slots, ep);
        return it == m_slots.end() ? std::nullopt : std::optional{it->first};
    }

    bool has_session(const node_id &id) const
    {
        auto it = m_slots.find(id);
        return it != m_slots.end() && it->second->session().has_value();
    }

    bool is_connected(const node_id &id) const
    {
        auto it = m_slots.find(id);
        return it != m_slots.end() && it->second->session().has_value() && it->second->session()->is_complete();
    }

    session_type *session_for(const node_id &id)
    {
        auto it = m_slots.find(id);
        if(it == m_slots.end() || !it->second->session().has_value())
            return nullptr;
        return &*it->second->session();
    }

    session_type *session_for_name(std::string_view node_name)
    {
        session_type *found = nullptr;
        for(auto &[id, slot] : m_slots)
            if(slot->record().node_name == node_name && slot->session() && (found == nullptr || slot->session()->is_complete()))
                found = &*slot->session();
        return found;
    }

    bool same_host_for(std::string_view node_name) const
    {
        std::optional<bool> same;
        for(const auto &[id, slot] : m_slots)
            if(slot->record().node_name == node_name && slot->session() && (!same || slot->session()->is_complete()))
                same = slot->session()->same_host();
        return same.value_or(false);
    }

    template<typename Fn>
    void for_each_connected(Fn &&fn)
    {
        m_table.for_each_connected(std::forward<Fn>(fn));
    }

    driver_type &driver_for(const node_id &id)
    {
        return m_slots.at(id)->driver();
    }

    std::uint32_t attempt_count(const node_id &id) const
    {
        auto it = m_slots.find(id);
        return it == m_slots.end() ? 0 : it->second->driver().attempt_count();
    }

    bool is_dead(const node_id &id) const
    {
        auto it = m_slots.find(id);
        return it != m_slots.end() && it->second->dead();
    }

    std::size_t slot_count() const noexcept
    {
        return m_slots.size();
    }

    void notify_dial_failed(const endpoint &ep)
    {
        auto it = detail::attributed_slot(m_slots, ep);
        if(it != m_slots.end())
            it->second->driver().notify_dial_failed();
    }

    // Every slot's redial is denied before any session is torn down, so no teardown can arm a redial. Each slot is then
    // one operation of the owner until it holds nothing and its driver has settled; a slot already reclaimed waits as one of
    // the registry's posted erases instead.
    void close(detail::pending_ops &owner)
    {
        for(auto &[id, slot] : m_slots)
            slot->driver().close();
        for(auto &[id, slot] : m_slots)
            slot->drain_into(owner);
        detail::hold_until_settled(owner, m_reclaims);
        m_reclaims.close();
    }

    void hang_up(const node_id &id)
    {
        auto it = m_slots.find(id);
        if(it != m_slots.end())
            it->second->hang_up();
    }

    void tear_down_stale(const node_id &id, disconnect_cause cause)
    {
        auto it = m_slots.find(id);
        if(it != m_slots.end())
            it->second->tear_down_stale(cause);
    }

private:
    detail::pending_ops m_reclaims;
    session_build_context<Policy> &m_build;
    table_type m_table;
    const typename table_type::slot_map &m_slots;
};

}

#endif
