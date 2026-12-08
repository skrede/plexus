#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_CONTROL_SENDER_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_CONTROL_SENDER_H

#include "plexus/wire/frame.h"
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
    {
    }

    control_sender(const control_sender &)            = delete;
    control_sender &operator=(const control_sender &) = delete;

    std::vector<std::byte> &payload() noexcept
    {
        return m_payload_scratch;
    }

    // Handshake control always carries session_id 0 — it is what mints the epoch.
    void send(wire::msg_type type)
    {
        wire::frame_header fhdr{.type = type, .flags = 0, .session_id = 0, .timestamp_ns = wire::now_timestamp_ns(), .payload_len = m_payload_scratch.size()};
        wire::encode_frame_into(m_frame_scratch, fhdr, m_payload_scratch);
        m_channel.send(m_frame_scratch);
    }

private:
    channel_type &m_channel;
    std::vector<std::byte> m_frame_scratch;
    std::vector<std::byte> m_payload_scratch;
};

}

#endif
