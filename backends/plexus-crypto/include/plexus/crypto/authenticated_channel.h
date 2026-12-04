#ifndef HPP_GUARD_PLEXUS_CRYPTO_AUTHENTICATED_CHANNEL_H
#define HPP_GUARD_PLEXUS_CRYPTO_AUTHENTICATED_CHANNEL_H

#include "plexus/crypto/aead_epoch.h"
#include "plexus/crypto/aead_cipher.h"
#include "plexus/crypto/key_schedule.h"

#include "plexus/crypto/detail/aead_path.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/close_cause.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/io/io_error.h"
#include "plexus/io/locality.h"
#include "plexus/io/byte_channel.h"
#include "plexus/io/security_event.h"
#include "plexus/io/polymorphic_byte_channel.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/detail/compat.h"

#include <span>
#include <array>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>

namespace plexus::crypto {

// Seals each header-on frame over a borrowed lower channel, the plaintext header as the AEAD AAD (RFC 8439), and rekeys
// the send direction before its counter nonce can wrap (RFC 9147). A bad tag on an ordered stream has no honest resync,
// so it closes the stream through on_protocol_close, not on_error.
template<typename Lower>
class authenticated_channel
{
public:
    authenticated_channel(Lower &lower, aead_cipher_id cipher, const derived_keys &keys, std::uint32_t initial_epoch = 0, std::uint64_t rekey_threshold = k_rekey_message_threshold)
            : m_lower(lower)
            , m_cipher(cipher)
            , m_send_key(keys.k_send)
            , m_recv_key(keys.k_recv)
            , m_send_epoch(initial_epoch)
            , m_recv_epoch(initial_epoch)
            , m_rekey_threshold(rekey_threshold)
            , m_send_seq(0)
            , m_recv_seq(0)
            , m_rekey_failed(false)
            , m_on_drop_cb()
            , m_on_security_cb()
    {
        wire_lower();
    }

    authenticated_channel(const authenticated_channel &)            = delete;
    authenticated_channel &operator=(const authenticated_channel &) = delete;
    authenticated_channel(authenticated_channel &&)                 = delete;
    authenticated_channel &operator=(authenticated_channel &&)      = delete;

    void send(std::span<const std::byte> bytes)
    {
        detail::stream_aead_send(*this, bytes);
    }

    void close()
    {
        m_lower.close();
    }

    io::endpoint remote_endpoint() const
    {
        return m_lower.remote_endpoint();
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_on_data_cb = std::move(cb);
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_lower.on_closed(std::move(cb));
    }

    void on_error(plexus::detail::move_only_function<void(io::io_error)> cb)
    {
        m_lower.on_error(std::move(cb));
    }

    void on_protocol_close(plexus::detail::move_only_function<void(wire::close_cause)> cb)
    {
        m_on_protocol_close_cb = std::move(cb);
    }

    void on_drop(plexus::detail::move_only_function<void(const io::detail::drop_event &)> cb)
    {
        m_on_drop_cb = std::move(cb);
    }

    void on_security(plexus::detail::move_only_function<void(const io::security_event &)> cb)
    {
        m_on_security_cb = std::move(cb);
    }

    std::uint32_t send_epoch() const noexcept
    {
        return m_send_epoch;
    }

    std::uint64_t send_sequence() const noexcept
    {
        return m_send_seq;
    }

    std::size_t backpressured() const
    {
        return m_lower.backpressured();
    }

    std::uint64_t scheduler_key() const
        requires requires(const Lower &l) { l.scheduler_key(); }
    {
        return m_lower.scheduler_key();
    }

private:
    template<typename C>
    friend void detail::rekey_send(C &);
    template<typename C>
    friend void detail::emit_security(C &, io::security_kind);
    template<typename C>
    friend void detail::emit_drop(C &, io::detail::drop_cause, io::locality);
    template<typename C>
    friend void detail::handle_protocol_close(C &, wire::close_cause);
    template<typename C>
    friend void detail::write_stream_frame(C &, std::span<const std::byte>);
    template<typename C>
    friend void detail::stream_aead_send(C &, std::span<const std::byte>);
    template<typename C>
    friend bool detail::open_stream_frame(C &, std::span<const std::byte>);
    template<typename C>
    friend bool detail::candidate_key_for(C &, std::uint8_t, aead_key &, bool &) noexcept;
    template<typename C>
    friend void detail::stream_aead_on_lower_data(C &, std::span<const std::byte>);

    Lower &m_lower;
    aead_cipher_id m_cipher;
    aead_key m_send_key;
    aead_key m_recv_key;
    std::uint32_t m_send_epoch;
    std::uint32_t m_recv_epoch;
    std::uint64_t m_rekey_threshold;
    std::uint64_t m_send_seq;
    std::uint64_t m_recv_seq;
    bool m_rekey_failed;
    std::vector<std::byte> m_seal_scratch;
    std::vector<std::byte> m_open_scratch;
    std::vector<std::byte> m_send_frame;
    std::vector<std::byte> m_recv_frame;
    plexus::detail::move_only_function<void(std::span<const std::byte>)> m_on_data_cb;
    plexus::detail::move_only_function<void(wire::close_cause)> m_on_protocol_close_cb;
    plexus::detail::move_only_function<void(const io::detail::drop_event &)> m_on_drop_cb;
    plexus::detail::move_only_function<void(const io::security_event &)> m_on_security_cb;

    void wire_lower()
    {
        m_lower.on_data([this](std::span<const std::byte> bytes) { detail::stream_aead_on_lower_data(*this, bytes); });
    }
};

}

static_assert(plexus::io::byte_channel<plexus::crypto::authenticated_channel<plexus::io::polymorphic_byte_channel>>,
              "authenticated_channel must satisfy byte_channel — check the seven verbs");

#endif
