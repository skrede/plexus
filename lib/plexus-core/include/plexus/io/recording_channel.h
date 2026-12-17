#ifndef HPP_GUARD_PLEXUS_IO_RECORDING_CHANNEL_H
#define HPP_GUARD_PLEXUS_IO_RECORDING_CHANNEL_H

#include "plexus/io/byte_channel.h"
#include "plexus/io/security_event.h"
#include "plexus/io/sealable_channel.h"
#include "plexus/io/polymorphic_byte_channel.h"

#include "plexus/io/recording/wire_record.h"

#include "plexus/io/security/session_keys.h"

#include "plexus/detail/compat.h"

#include <span>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace plexus::io {

// A lossless byte_channel decorator that owns its lower channel and taps the full framed bytes in both directions,
// forwarding them verbatim, so a capture is byte-identical to what the lower channel sent or received. The engine binds
// a posted sink to on_wire at the channel-mint point, so a frame reaches the single-writer ring on the executor, never
// from the io thread.
template<typename Lower>
class recording_channel
{
public:
    using wire_tap = plexus::detail::move_only_function<void(recording::wire_direction, std::uint64_t, std::span<const std::byte>)>;

    static constexpr bool self_securing = self_securing_channel<Lower>;

    explicit recording_channel(std::unique_ptr<Lower> lower)
            : m_lower(std::move(lower))
            , m_send_seq(0)
            , m_recv_seq(0)
    {
        wire_lower();
    }

    recording_channel(const recording_channel &)            = delete;
    recording_channel &operator=(const recording_channel &) = delete;
    recording_channel(recording_channel &&)                 = delete;
    recording_channel &operator=(recording_channel &&)      = delete;

    // The per-direction sequence is local and transport-uniform: a frame in one node's out run and missing from the
    // peer's in run is a drop found by sequence arithmetic alone, with no reference to either node's clock.
    void send(std::span<const std::byte> bytes)
    {
        if(m_on_wire)
            m_on_wire(recording::wire_direction::out, m_send_seq++, bytes);
        m_lower->send(bytes);
    }

    void close()
    {
        m_lower->close();
    }

    endpoint remote_endpoint() const
    {
        return m_lower->remote_endpoint();
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_on_data_cb = std::move(cb);
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_lower->on_closed(std::move(cb));
    }

    void on_error(plexus::detail::move_only_function<void(io_error)> cb)
    {
        m_lower->on_error(std::move(cb));
    }

    void on_protocol_close(plexus::detail::move_only_function<void(wire::close_cause)> cb)
    {
        m_lower->on_protocol_close(std::move(cb));
    }

    // Forwarded only when the Lower has them, so a Lower without an occupancy signal stays off the egress scheduler's
    // poll path rather than having the call forced onto it.
    std::size_t backpressured() const
        requires requires(const Lower &l) { l.backpressured(); }
    {
        return m_lower->backpressured();
    }

    std::uint64_t scheduler_key() const
        requires requires(const Lower &l) { l.scheduler_key(); }
    {
        return m_lower->scheduler_key();
    }

    std::size_t max_frame_bytes() const
        requires requires(const Lower &l) { l.max_frame_bytes(); }
    {
        return m_lower->max_frame_bytes();
    }

    std::size_t write_queue_capacity() const
        requires requires(const Lower &l) { l.write_queue_capacity(); }
    {
        return m_lower->write_queue_capacity();
    }

    void on_drop(plexus::detail::move_only_function<void(const detail::drop_event &)> cb)
        requires requires(Lower &l, plexus::detail::move_only_function<void(const detail::drop_event &)> c) { l.on_drop(std::move(c)); }
    {
        m_lower->on_drop(std::move(cb));
    }

    void on_security(plexus::detail::move_only_function<void(const security_event &)> cb)
        requires requires(Lower &l, plexus::detail::move_only_function<void(const security_event &)> c) { l.on_security(std::move(c)); }
    {
        m_lower->on_security(std::move(cb));
    }

    bool engage(const security::session_keys &keys)
        requires sealable_channel<Lower>
    {
        return m_lower->engage(keys);
    }

    void on_wire(wire_tap cb)
    {
        m_on_wire = std::move(cb);
    }

private:
    std::unique_ptr<Lower> m_lower;
    plexus::detail::move_only_function<void(std::span<const std::byte>)> m_on_data_cb;
    wire_tap m_on_wire;
    std::uint64_t m_send_seq;
    std::uint64_t m_recv_seq;

    void wire_lower()
    {
        m_lower->on_data(
                [this](std::span<const std::byte> bytes)
                {
                    if(m_on_wire)
                        m_on_wire(recording::wire_direction::in, m_recv_seq++, bytes);
                    if(m_on_data_cb)
                        m_on_data_cb(bytes);
                });
    }
};

// False for every bare channel type, so a default node asserts at compile time that the decorator is absent.
template<typename T>
inline constexpr bool is_recording_channel_v = false;

template<typename Lower>
inline constexpr bool is_recording_channel_v<recording_channel<Lower>> = true;

}

static_assert(plexus::io::byte_channel<plexus::io::recording_channel<plexus::io::polymorphic_byte_channel>>, "recording_channel must satisfy byte_channel — check the seven verbs");

#endif
