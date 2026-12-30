#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_DIRECTORY_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_DIRECTORY_H

#include "plexus/io/detail/slot_table.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/peer_session.h"

#include "plexus/node_id.h"

#include <cstdint>
#include <optional>
#include <string_view>

namespace plexus::io::detail {

template<typename Policy, typename Transport, typename Clock>
class session_directory
{
    using slot_map = typename slot_table<Policy, Transport, Clock>::slot_map;

public:
    using session_type = peer_session<Policy>;

    explicit session_directory(const slot_map &slots) noexcept
            : m_slots(slots)
    {
    }

    session_directory(const session_directory &)            = delete;
    session_directory &operator=(const session_directory &) = delete;

    bool has_session(const node_id &id) const
    {
        auto it = m_slots.find(id);
        return it != m_slots.end() && it->second->session().has_value();
    }

    bool is_connected(const node_id &id) const
    {
        auto it = m_slots.find(id);
        return it != m_slots.end() && it->second->session().has_value() && it->second->session()->status().is_complete();
    }

    bool is_dead(const node_id &id) const
    {
        auto it = m_slots.find(id);
        return it != m_slots.end() && it->second->driver().is_surrendered();
    }

    std::uint32_t attempt_count(const node_id &id) const
    {
        auto it = m_slots.find(id);
        return it == m_slots.end() ? 0 : it->second->driver().attempt_count();
    }

    std::optional<node_id> id_for_endpoint(const endpoint &ep) const
    {
        for(const auto &[id, slot] : m_slots)
            if(slot->record().dial_endpoint == ep && !slot->record().claim_released)
                return id;
        return std::nullopt;
    }

    // A card reaches its slot even while no reach would act on it, so a session or dial still using the old address hears of
    // the new one.
    void note_card(const node_id &id, const endpoint &ep)
    {
        auto it = m_slots.find(id);
        if(it != m_slots.end())
            it->second->note_card(ep);
    }

    bool relocating(const node_id &id) const
    {
        auto it = m_slots.find(id);
        return it != m_slots.end() && it->second->relocating();
    }

    bool same_host_for(std::string_view node_name) const
    {
        std::optional<bool> same;
        for(const auto &[id, slot] : m_slots)
            if(slot->record().node_name == node_name && slot->session() && (!same || slot->session()->status().is_complete()))
                same = slot->session()->status().same_host();
        return same.value_or(false);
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
            if(slot->record().node_name == node_name && slot->session() && (found == nullptr || slot->session()->status().is_complete()))
                found = &*slot->session();
        return found;
    }

    // A peer that both dials and accepts holds two sessions under two slot keys but one proven
    // identity, and the table is keyed by that identity.
    bool any_session_for(const node_id &proven) const
    {
        bool found = false;
        for_each_connected([&](const node_id &, session_type &s) { found = found || s.status().peer_identity() == proven; });
        return found;
    }

    // An accepted session's slot key is provisional, so the table is scanned by handshake-proven identity, mirroring
    // relay_role::broadcast's loop guard.
    session_type *session_by_identity(const node_id &proven)
    {
        session_type *found = nullptr;
        for_each_connected(
                [&](const node_id &, session_type &s)
                {
                    if(s.status().peer_identity() == proven)
                        found = &s;
                });
        return found;
    }

    // An accepted survivor waits under a provisional key while a dialed slot still in service holds its identity's key.
    session_type *live_session_for(const node_id &id)
    {
        session_type *s = session_for(id);
        return s != nullptr && s->status().is_complete() ? s : session_by_identity(id);
    }

    // Matched by label, not key: an accepted survivor waiting under a provisional key carries its label.
    bool carries_label(std::string_view node_name) const
    {
        bool found = false;
        for_each_connected([&](const node_id &, session_type &s) { found = found || s.status().msg_peer().node_name == node_name; });
        return found;
    }

private:
    const slot_map &m_slots;

    template<typename Fn>
    void for_each_connected(Fn &&fn) const
    {
        for(const auto &[id, slot] : m_slots)
            if(slot->session() && slot->session()->status().is_complete())
                fn(id, *slot->session());
    }
};

}

#endif
