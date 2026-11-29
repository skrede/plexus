#ifndef HPP_GUARD_PLEXUS_CRYPTO_SEALING_CHANNEL_H
#define HPP_GUARD_PLEXUS_CRYPTO_SEALING_CHANNEL_H

#include "plexus/crypto/aead_cipher.h"
#include "plexus/crypto/key_schedule.h"
#include "plexus/crypto/authenticated_channel.h"

#include "plexus/crypto/detail/sealing_relay.h"

#include "plexus/wire/handshake.h"
#include "plexus/wire/close_cause.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/byte_channel.h"
#include "plexus/io/polymorphic_byte_channel.h"

#include "plexus/io/security/session_keys.h"

#include "plexus/io/recording/wire_record.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/detail/compat.h"

#include <span>
#include <memory>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::crypto {

// Passes frames through until engage() installs a session's keys, then seals every frame with an authenticated_channel
// over a relay. The inner channel's handlers are registered once, here: engage runs inside the inner's delivery, where
// registering again would destroy the closure that is running.
template<typename Inner>
class sealing_channel
{
public:
    using wire_tap = plexus::detail::move_only_function<void(io::recording::wire_direction, std::uint64_t, std::span<const std::byte>)>;

    explicit sealing_channel(std::unique_ptr<Inner> inner)
            : m_inner(std::move(inner))
            , m_relay(*m_inner)
            , m_sealed()
            , m_on_protocol_close_cb()
            , m_on_data_cb()
    {
        wire_inner();
    }

    sealing_channel(const sealing_channel &)            = delete;
    sealing_channel &operator=(const sealing_channel &) = delete;
    sealing_channel(sealing_channel &&)                 = delete;
    sealing_channel &operator=(sealing_channel &&)      = delete;

    void send(std::span<const std::byte> bytes)
    {
        if(m_sealed)
            m_sealed->send(bytes);
        else
            m_inner->send(bytes);
    }

    bool engage(const io::security::session_keys &keys)
    {
        if(m_sealed || keys.cipher != wire::cipher_offer_bits::chacha20_poly1305 || !sealable_scheme(m_inner->remote_endpoint().scheme))
            return false;
        m_sealed.emplace(m_relay, aead_cipher_id::chacha20_poly1305, derived_keys{.k_send = keys.send, .k_recv = keys.recv});
        m_sealed->on_data([this](std::span<const std::byte> bytes) { deliver_up(bytes); });
        m_sealed->on_protocol_close([this](wire::close_cause cause) { protocol_close_up(cause); });
        return true;
    }

    void close()
    {
        m_inner->close();
    }

    io::endpoint remote_endpoint() const
    {
        return m_inner->remote_endpoint();
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_on_data_cb = std::move(cb);
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_inner->on_closed(std::move(cb));
    }

    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_inner->on_error(std::move(cb));
    }

    void on_protocol_close(plexus::detail::move_only_function<void(wire::close_cause)> cb)
    {
        m_on_protocol_close_cb = std::move(cb);
    }

    std::size_t backpressured() const
        requires requires(const Inner &i) { i.backpressured(); }
    {
        return m_inner->backpressured();
    }

    std::uint64_t scheduler_key() const
        requires requires(const Inner &i) { i.scheduler_key(); }
    {
        return m_inner->scheduler_key();
    }

    // Every frame grows by the key-epoch byte and the tag once sealed, so a frame admitted at the inner queue cap or
    // frame ceiling would be refused below the seal.
    std::size_t write_queue_capacity() const
        requires requires(const Inner &i) { i.write_queue_capacity(); }
    {
        return less_seal_overhead(m_inner->write_queue_capacity());
    }

    std::size_t max_frame_bytes() const
        requires requires(const Inner &i) { i.max_frame_bytes(); }
    {
        return less_seal_overhead(m_inner->max_frame_bytes());
    }

    void on_drop(plexus::detail::move_only_function<void(const io::detail::drop_event &)> cb)
        requires requires(Inner &i, plexus::detail::move_only_function<void(const io::detail::drop_event &)> c) { i.on_drop(std::move(c)); }
    {
        m_inner->on_drop(std::move(cb));
    }

    void on_wire(wire_tap cb)
        requires requires(Inner &i, wire_tap t) { i.on_wire(std::move(t)); }
    {
        m_inner->on_wire(std::move(cb));
    }

private:
    static constexpr std::size_t k_seal_overhead = 1 + k_aead_tag_len;

    std::unique_ptr<Inner> m_inner;
    detail::sealing_relay<Inner> m_relay;
    std::optional<authenticated_channel<detail::sealing_relay<Inner>>> m_sealed;
    plexus::detail::move_only_function<void(wire::close_cause)> m_on_protocol_close_cb;
    plexus::detail::move_only_function<void(std::span<const std::byte>)> m_on_data_cb;

    // Stream and whole-message schemes only: datagram legs need a record layer below the envelope, and TLS and DTLS
    // secure themselves.
    static bool sealable_scheme(std::string_view scheme) noexcept
    {
        return scheme == "tcp" || scheme == "unix" || scheme == "inproc";
    }

    static std::size_t less_seal_overhead(std::size_t bytes) noexcept
    {
        return bytes > k_seal_overhead ? bytes - k_seal_overhead : 0;
    }

    // Decided per delivery, so a sealed frame that shares a read with the frame whose handler engaged is opened.
    void wire_inner()
    {
        m_inner->on_data(
                [this](std::span<const std::byte> bytes)
                {
                    if(m_sealed)
                        m_relay.deliver(bytes);
                    else
                        deliver_up(bytes);
                });
        m_inner->on_protocol_close([this](wire::close_cause cause) { protocol_close_up(cause); });
    }

    void deliver_up(std::span<const std::byte> bytes)
    {
        if(m_on_data_cb)
            m_on_data_cb(bytes);
    }

    void protocol_close_up(wire::close_cause cause)
    {
        if(m_on_protocol_close_cb)
            m_on_protocol_close_cb(cause);
    }
};

}

static_assert(plexus::io::byte_channel<plexus::crypto::sealing_channel<plexus::io::polymorphic_byte_channel>>, "sealing_channel must satisfy byte_channel — check the seven verbs");

#endif
