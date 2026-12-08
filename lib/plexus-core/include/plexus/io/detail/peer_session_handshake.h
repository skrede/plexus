#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_HANDSHAKE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_HANDSHAKE_H

#include "plexus/io/handshake_protocol.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"
#include "plexus/wire/heartbeat.h"
#include "plexus/wire/frame_codec.h"

namespace plexus::io::detail {

inline wire::handshake_status status_for(handshake_outcome outcome) noexcept
{
    switch(outcome)
    {
        case handshake_outcome::reject_version:
            return wire::handshake_status::version_incompatible;
        case handshake_outcome::reject_identity:
            return wire::handshake_status::identity_conflict;
        case handshake_outcome::reject_unauthorized:
            return wire::handshake_status::unauthorized;
        default:
            return wire::handshake_status::accepted;
    }
}

// Handshake control always carries session_id 0 — it is what mints the epoch.
template<typename Session>
void send_control(Session &s, wire::msg_type type)
{
    wire::frame_header fhdr{.type = type, .flags = 0, .session_id = 0, .timestamp_ns = wire::now_timestamp_ns(), .payload_len = s.m_payload_scratch.size()};
    wire::encode_frame_into(s.m_frame_scratch, fhdr, s.m_payload_scratch);
    s.m_channel.send(s.m_frame_scratch);
}

}

#endif
