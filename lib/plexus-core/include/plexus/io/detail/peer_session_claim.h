#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_CLAIM_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_CLAIM_H

#include "plexus/io/endpoint.h"

#include "plexus/log/logger.h"

#include <ranges>
#include <cstdint>
#include <algorithm>

namespace plexus::io::detail {

enum class slot_claim : std::uint8_t
{
    held,
    created,
    endpoint_claimed,
};

// A dial in flight or a live session holds a slot to its endpoint until it settles, and a closed driver never dials again.
template<typename Slot>
bool stale_dial_target(Slot &slot, const endpoint &ep)
{
    const bool live = slot.session() && !slot.session()->pending().closing();
    return slot.record().dial_endpoint != ep && !slot.driver().pending().closing() && !slot.driver().dialing() && !live;
}

inline void warn_endpoint_claimed(log::logger &logger)
{
    logger.warn("plexus: dial endpoint already claimed by another peer — slot not created");
}

// A dialed channel, or a failed dial, belongs to the slot whose driver is dialing its endpoint, else to the slot still
// claiming it, so a slot that released its endpoint only ever hears about the dial it made itself.
template<typename Slots>
std::ranges::iterator_t<Slots> attributed_slot(Slots &slots, const endpoint &ep)
{
    const auto at = [&ep](const auto &entry) { return entry.second->record().dial_endpoint == ep; };
    auto it       = std::ranges::find_if(slots, [&at](const auto &entry) { return at(entry) && entry.second->driver().dialing(); });
    if(it != std::ranges::end(slots))
        return it;
    return std::ranges::find_if(slots, [&at](const auto &entry) { return at(entry) && !entry.second->record().claim_released; });
}

}

#endif
