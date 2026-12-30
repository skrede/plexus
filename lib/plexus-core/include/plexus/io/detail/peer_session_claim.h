#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_CLAIM_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_CLAIM_H

#include "plexus/io/endpoint.h"

#include "plexus/log/logger.h"

#include <cstdint>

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

}

#endif
