#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_CONTROL_SENDER_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_CONTROL_SENDER_H

#include "plexus/io/detail/engine_internal.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/heartbeat.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/policy.h"

#include <vector>
#include <cstddef>

namespace plexus::io::detail {

template<typename Policy>
class control_sender
{
    using channel_type = typename Policy::byte_channel_type;

public:
    explicit control_sender(channel_type &channel)
            : m_channel(channel)
            , m_frame_scratch()
            , m_payload_scratch()
            , m_declines_relay(false)
    {
    }

    control_sender(const control_sender &)            = delete;
    control_sender &operator=(const control_sender &) = delete;

    std::vector<std::byte> &payload() noexcept
    {
        return m_payload_scratch;
    }

    void send(engine_internal_t, wire::msg_type type)
    {
        send_frame(type);
    }

    void set_declines_relay(bool declines) noexcept
    {
        m_declines_relay = declines;
    }

    void emit_heartbeat()
    {
        wire::heartbeat hb;
        if(m_declines_relay)
            hb.reserved |= wire::k_heartbeat_relay_decline_flag;
        wire::encode_heartbeat_into(m_payload_scratch, hb);
        send_frame(wire::msg_type::heartbeat);
    }

private:
    channel_type &m_channel;
    std::vector<std::byte> m_frame_scratch;
    std::vector<std::byte> m_payload_scratch;
    bool m_declines_relay;

    // Handshake control always carries session_id 0 — it is what mints the epoch.
    void send_frame(wire::msg_type type)
    {
        wire::frame_header fhdr{.type = type, .flags = 0, .session_id = 0, .timestamp_ns = wire::now_timestamp_ns(), .payload_len = m_payload_scratch.size()};
        wire::encode_frame_into(m_frame_scratch, fhdr, m_payload_scratch);
        m_channel.send(m_frame_scratch);
    }
};

}

#endif
