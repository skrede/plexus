#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_TABLE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SLOT_TABLE_H

#include "plexus/io/detail/pending_ops.h"
#include "plexus/io/detail/session_slot.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/node_name.h"
#include "plexus/io/session_build_context.h"

#include "plexus/node_id.h"

#include <map>
#include <memory>
#include <ranges>
#include <string>
#include <cstdint>
#include <utility>
#include <algorithm>

namespace plexus::io::detail {

// The map owns each slot through a unique_ptr and every closure holds its slot by reference, so moving a slot's entry
// to another key leaves those captures, and a reclaim's by-address erase, on the same slot.
template<typename Policy, typename Transport, typename Clock>
class slot_table
{
    using channel_type = typename Policy::byte_channel_type;
    using slot_type    = session_slot<Policy, Transport, Clock>;

public:
    using slot_map = std::map<node_id, std::unique_ptr<slot_type>>;

    slot_table(Transport &transport, session_build_context<Policy> &build, pending_ops &reclaims)
            : m_slots()
            , m_transport(transport)
            , m_reclaims(reclaims)
            , m_next_serial(1)
            , m_next_inbound(1)
            , m_build(build)
    {
    }

    slot_table(const slot_table &)            = delete;
    slot_table &operator=(const slot_table &) = delete;

    const slot_map &slots() const noexcept
    {
        return m_slots;
    }

    template<typename Fn>
    void for_each_connected(Fn &&fn)
    {
        for(auto &[id, slot] : m_slots)
            if(slot->session() && slot->session()->status().is_complete())
                fn(id, *slot->session());
    }

    void emplace_dialed(const node_id &id, const endpoint &ep, const std::string &node_name)
    {
        auto slot = std::make_unique<slot_type>(*this, m_transport, m_build, id, ep, node_name, m_next_serial++);
        slot->wire_driver();
        m_slots.emplace(id, std::move(slot));
    }

    // The inbound id taken is one no slot holds, so an accepted slot is always fresh.
    slot_type &emplace_inbound()
    {
        const node_id id = fresh_key();
        auto slot        = std::make_unique<slot_type>(*this, m_transport, m_build, id, endpoint{}, node_name_of(id), m_next_serial++);
        return *m_slots.emplace(id, std::move(slot)).first->second;
    }

    // A channel no slot claims leaves through a fresh slot of its own, keyed like an accept, whose cell retires it.
    void retire_unclaimed(std::unique_ptr<channel_type> channel)
    {
        auto &slot = emplace_inbound();
        slot.reclaim();
        slot.rebuild(std::move(channel), false);
    }

    bool endpoint_claimed(const node_id &id, const endpoint &ep) const
    {
        for(const auto &[other, slot] : m_slots)
            if(other != id && slot->record().dial_endpoint == ep && !slot->record().claim_released)
                return true;
        return false;
    }

    void leave_service(slot_type &slot)
    {
        slot.reclaim();
        vacate(slot);
    }

    // The vacated key passes to a complete session already labeled with it that waits under another key.
    void vacate(slot_type &slot)
    {
        const node_id key = entry_of(slot)->first;
        const node_id id  = fresh_key();
        move_to(slot, id);
        slot.rename(id);
        slot.record().claim_released = true;
        hand_on(key);
    }

    void take_identity(slot_type &slot, const node_id &proven)
    {
        relabel(slot, proven);
        file_under_identity(slot, proven);
    }

    void count_reclaim()
    {
        m_reclaims.begin();
    }

    void erase_reclaimed(slot_type &slot)
    {
        auto it = entry_of(slot);
        if(it != m_slots.end() && slot.holds_nothing())
            m_slots.erase(it);
        m_reclaims.end();
    }

private:
    slot_map m_slots;
    Transport &m_transport;
    pending_ops &m_reclaims;
    std::uint32_t m_next_serial;
    std::uint64_t m_next_inbound;
    session_build_context<Policy> &m_build;

    node_id fresh_key()
    {
        node_id id = inbound_slot_id(m_next_inbound++);
        while(m_slots.contains(id))
            id = inbound_slot_id(m_next_inbound++);
        return id;
    }

    // Frames a channel captured before the relabel keep the label they were captured under.
    void relabel(slot_type &slot, const node_id &id)
    {
        slot.rename(id);
        if(m_build.on_relabel && slot.record().channel)
            m_build.on_relabel(*slot.record().channel, id);
    }

    // A slot still in service keeps the key unless it is idle: the newcomer waits under its provisional key with the
    // proven labels until that slot leaves service.
    void file_under_identity(slot_type &slot, const node_id &proven)
    {
        auto held = m_slots.find(proven);
        if(held != m_slots.end() && held->second.get() != &slot)
        {
            if(held->second->out_of_service())
                vacate(*held->second);
            else if(held->second->idle())
                leave_service(*held->second);
        }
        if(!m_slots.contains(proven))
            move_to(slot, proven);
    }

    typename slot_map::iterator entry_of(slot_type &slot)
    {
        return std::ranges::find_if(m_slots, [&slot](const auto &entry) { return entry.second.get() == &slot; });
    }

    void move_to(slot_type &slot, const node_id &key)
    {
        auto entry  = m_slots.extract(entry_of(slot));
        entry.key() = key;
        m_slots.insert(std::move(entry));
    }

    void hand_on(const node_id &key)
    {
        const auto waits = [&key](const auto &entry)
        {
            const auto &s = *entry.second;
            return entry.first != key && s.record().peer_id == key && s.session() && s.session()->status().is_complete();
        };
        auto waiting = std::ranges::find_if(m_slots, waits);
        if(waiting != m_slots.end() && !m_slots.contains(key))
            move_to(*waiting->second, key);
    }
};

}

#endif
