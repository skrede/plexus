#ifndef HPP_GUARD_PLEXUS_IO_PEER_SESSION_REGISTRY_H
#define HPP_GUARD_PLEXUS_IO_PEER_SESSION_REGISTRY_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/reconnect.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/peer_session.h"
#include "plexus/io/disconnect_cause.h"
#include "plexus/io/transport_backend.h"
#include "plexus/io/session_build_context.h"

#include "plexus/io/detail/slot_table.h"
#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/session_directory.h"
#include "plexus/io/detail/peer_session_claim.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include "plexus/log/logger.h"

#include <chrono>
#include <memory>
#include <string>
#include <cstddef>
#include <utility>
#include <optional>
#include <algorithm>

namespace plexus::io {

template<typename Policy, typename Transport, typename Clock = std::chrono::steady_clock>
    requires plexus::Policy<Policy> && transport_backend<Transport, Policy>
class peer_session_registry
{
    using table_type = detail::slot_table<Policy, Transport, Clock>;

public:
    using session_type   = peer_session<Policy>;
    using driver_type    = reconnect<Policy, Transport, Clock>;
    using channel_type   = typename Policy::byte_channel_type;
    using directory_type = detail::session_directory<Policy, Transport, Clock>;

    peer_session_registry(Transport &transport, session_build_context<Policy> &build)
            : m_reclaims()
            , m_build(build)
            , m_table(transport, build, m_reclaims)
            , m_slots(m_table.slots())
            , m_directory(m_slots)
    {
    }

    directory_type &directory() noexcept
    {
        return m_directory;
    }

    const directory_type &directory() const noexcept
    {
        return m_directory;
    }

    // A torn-down accepted slot still filed under id is moved aside first, since it will never dial; an idle dialed slot
    // whose card now names another endpoint leaves service the way a superseded slot does.
    detail::slot_claim ensure_slot(const node_id &id, const endpoint &ep, const std::string &node_name)
    {
        auto held        = m_slots.find(id);
        const bool stale = held != m_slots.end() && detail::stale_dial_target(*held->second, ep);
        if(held != m_slots.end() && (m_reclaims.closing() || !(stale || held->second->out_of_service())))
            return detail::slot_claim::held;
        if(m_table.endpoint_claimed(id, ep))
        {
            detail::warn_endpoint_claimed(m_build.logger);
            return detail::slot_claim::endpoint_claimed;
        }
        if(held != m_slots.end() && stale)
            m_table.leave_service(*held->second);
        else if(held != m_slots.end())
            m_table.vacate(*held->second);
        m_table.emplace_dialed(id, ep, node_name);
        return detail::slot_claim::created;
    }

    void build_session_for_dial(dial_token token, std::unique_ptr<channel_type> channel)
    {
        auto it = slot_of(token);
        if(it == m_slots.end() || it->second->driver().token() != token)
            return m_table.retire_unclaimed(std::move(channel));
        it->second->driver().note_dial_answered();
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

    template<typename Fn>
    void for_each_connected(Fn &&fn)
    {
        m_table.for_each_connected(std::forward<Fn>(fn));
    }

    std::optional<node_id> id_for_dial(dial_token token) const
    {
        auto it = slot_of(token);
        return it == m_slots.end() ? std::nullopt : std::optional{it->first};
    }

    driver_type &driver_for(const node_id &id)
    {
        return m_slots.at(id)->driver();
    }

    std::size_t slot_count() const noexcept
    {
        return m_slots.size();
    }

    // The end of a dial its driver has given up reaches the slot as a canceled one. That counts for nothing, but a peer that
    // has moved is followed.
    void notify_dial_failed(dial_token token, io_error e)
    {
        auto it = slot_of(token);
        if(it != m_slots.end())
            it->second->note_dial_failed(it->second->driver().token() == token ? e : io_error::operation_aborted);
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
    directory_type m_directory;

    typename table_type::slot_map::const_iterator slot_of(dial_token token) const
    {
        return std::ranges::find_if(m_slots, [&token](const auto &entry) { return entry.second->driver().token().index == token.index; });
    }
};

}

#endif
