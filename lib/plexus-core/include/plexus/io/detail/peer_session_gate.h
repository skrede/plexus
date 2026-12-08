#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_GATE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_GATE_H

#include "plexus/wire/frame.h"

#include <cstdint>

namespace plexus::io::detail {

enum class gate_verdict : std::uint8_t
{
    admit,
    unestablished,
    malformed,
};

// decode_header casts the type byte unchecked, so a byte outside the enumeration reaches this switch. It has no
// default arm so that a new msg_type fails the build under -Wswitch until it is given a verdict here.
constexpr gate_verdict classify(bool complete, wire::msg_type type) noexcept
{
    switch(type)
    {
        case wire::msg_type::handshake_req:
        case wire::msg_type::handshake_resp:
            return gate_verdict::admit;
        case wire::msg_type::unidirectional:
        case wire::msg_type::subscribe:
        case wire::msg_type::unsubscribe:
        case wire::msg_type::fetch_latched:
        case wire::msg_type::rpc_request:
        case wire::msg_type::rpc_response:
        case wire::msg_type::subscribe_response:
        case wire::msg_type::heartbeat:
        case wire::msg_type::declare:
        case wire::msg_type::peer_report:
        case wire::msg_type::forwarded:
        case wire::msg_type::companion_ready:
        case wire::msg_type::companion_withdrawn:
        case wire::msg_type::companion_switch:
        case wire::msg_type::companion_offer:
            return complete ? gate_verdict::admit : gate_verdict::unestablished;
        // Neither side has a consumer for these, so they are malformed in every state.
        case wire::msg_type::bidirectional:
        case wire::msg_type::fetch_metadata:
            return gate_verdict::malformed;
    }
    return gate_verdict::malformed;
}

}

#endif
