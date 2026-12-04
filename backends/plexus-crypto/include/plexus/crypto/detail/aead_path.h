#ifndef HPP_GUARD_PLEXUS_CRYPTO_DETAIL_AEAD_PATH_H
#define HPP_GUARD_PLEXUS_CRYPTO_DETAIL_AEAD_PATH_H

#include "plexus/crypto/aead_epoch.h"
#include "plexus/crypto/aead_cipher.h"
#include "plexus/crypto/key_schedule.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/close_cause.h"
#include "plexus/wire/frame_codec.h"

#include "plexus/io/locality.h"
#include "plexus/io/security_event.h"

#include "plexus/io/detail/drop_event.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>

namespace plexus::crypto::detail {

template<typename Ch>
void emit_security(Ch &c, io::security_kind kind)
{
    if(c.m_on_security_cb)
        c.m_on_security_cb(io::security_event{.kind = kind, .peer = node_id{}, .cause = io::security_cause::none});
}

template<typename Ch>
void emit_drop(Ch &c, io::detail::drop_cause cause, io::locality transport = io::locality::remote)
{
    if(c.m_on_drop_cb)
        c.m_on_drop_cb(io::detail::drop_event{.cause = cause, .transport = transport});
}

template<typename Ch>
void drop_unsealed(Ch &c)
{
    emit_drop(c, io::detail::drop_cause::malformed, io::locality::local);
    emit_security(c, io::security_kind::local_crypto_failure);
}

// A failed derivation keeps the current key, its sequence still far from the nonce wrap, and retries on the next send.
// Frames still go out sealed under the current key, so the failure is reported once until a rekey succeeds, not per send.
template<typename Ch>
void rekey_send(Ch &c)
{
    aead_key next{};
    if(!derive_forward(c.m_send_key, next))
    {
        if(!std::exchange(c.m_rekey_failed, true))
            emit_security(c, io::security_kind::local_crypto_failure);
        return;
    }
    c.m_send_key = next;
    ++c.m_send_epoch;
    c.m_send_seq     = 0;
    c.m_rekey_failed = false;
    emit_security(c, io::security_kind::rekey);
}

template<typename Ch>
void handle_protocol_close(Ch &c, wire::close_cause cause)
{
    if(c.m_on_protocol_close_cb)
        c.m_on_protocol_close_cb(cause);
    c.close();
}

// A sealed stream frame grows by the key-epoch byte and the tag.
inline constexpr std::size_t k_stream_seal_overhead = 1 + k_aead_tag_len;

inline std::size_t less_seal_overhead(std::size_t bytes) noexcept
{
    return bytes > k_stream_seal_overhead ? bytes - k_stream_seal_overhead : 0;
}

template<typename Ch>
void write_stream_frame(Ch &c, std::span<const std::byte> header)
{
    c.m_send_frame.resize(wire::header_size + 1 + c.m_seal_scratch.size());
    std::copy(header.begin(), header.end(), c.m_send_frame.begin());
    c.m_send_frame[wire::header_size] = static_cast<std::byte>(c.m_send_epoch & 0xffu);
    std::copy(c.m_seal_scratch.begin(), c.m_seal_scratch.end(), c.m_send_frame.begin() + wire::header_size + 1);
}

template<typename Ch>
void stream_aead_send(Ch &c, std::span<const std::byte> data)
{
    auto header = wire::decode_header(data);
    if(!header)
        return drop_unsealed(c);
    const auto payload  = data.subspan(wire::header_size);
    header->payload_len = payload.size() + k_stream_seal_overhead;
    const auto aad      = wire::encode_header(*header);

    if(c.m_send_seq >= c.m_rekey_threshold)
        rekey_send(c);

    // Only 8 bits of epoch ride the wire, so seal masks to that domain to match the receiver's open.
    const auto nonce = make_nonce(c.m_send_epoch & 0xffu, c.m_send_seq);
    // The receiver counts the frames it opens, so only a sealed frame consumes a sequence; an unsealed one never reached the wire.
    if(!seal(c.m_cipher, c.m_send_key, nonce, aad, payload, c.m_seal_scratch))
        return drop_unsealed(c);
    ++c.m_send_seq;

    write_stream_frame(c, aad);
    c.m_lower.send(c.m_send_frame);
}

// Resolves the receive key epoch_byte names without committing it: the next epoch's key is derived into out, and the
// caller installs it only after open() verifies a frame under it (RFC 8446 4.6.3, RFC 9001 6.2-6.3, RFC 9147 4.5.1).
template<typename Ch>
bool candidate_key_for(Ch &c, std::uint8_t epoch_byte, aead_key &out, bool &advances) noexcept
{
    const auto current_low = static_cast<std::uint8_t>(c.m_recv_epoch & 0xffu);
    if(epoch_byte == current_low)
    {
        out      = c.m_recv_key;
        advances = false;
        return true;
    }
    const auto next_low = static_cast<std::uint8_t>((c.m_recv_epoch + 1) & 0xffu);
    if(epoch_byte == next_low)
    {
        // One forward derivation per next-epoch frame runs before the tag check, bounded by the link rate with no
        // amplification; for a datagram the replay window cannot gate it, since the advance resets that window.
        advances = true;
        return derive_forward(c.m_recv_key, out);
    }
    return false;
}

template<typename Ch>
bool open_stream_frame(Ch &c, std::span<const std::byte> bytes)
{
    const auto epoch_byte = static_cast<std::uint8_t>(bytes[wire::header_size]);
    aead_key candidate{};
    bool advances = false;
    if(!candidate_key_for(c, epoch_byte, candidate, advances))
        return false;
    const auto nonce = make_nonce(epoch_byte, advances ? 0 : c.m_recv_seq);
    if(!open(c.m_cipher, candidate, nonce, bytes.first(wire::header_size), bytes.subspan(wire::header_size + 1), c.m_open_scratch))
        return false;

    if(advances)
    {
        c.m_recv_key = candidate;
        ++c.m_recv_epoch;
        c.m_recv_seq = 0;
    }
    ++c.m_recv_seq;
    return true;
}

template<typename Ch>
void stream_aead_on_lower_data(Ch &c, std::span<const std::byte> bytes)
{
    if(bytes.size() < wire::header_size + k_stream_seal_overhead)
        return handle_protocol_close(c, wire::close_cause::buffer_overflow);

    const auto header = wire::decode_header(bytes);
    if(!header || header->payload_len != bytes.size() - wire::header_size)
        return handle_protocol_close(c, wire::close_cause::invalid_magic);

    if(!open_stream_frame(c, bytes))
        return handle_protocol_close(c, wire::close_cause::invalid_magic);

    wire::encode_frame_into(c.m_recv_frame, *header, c.m_open_scratch);
    if(c.m_on_data_cb)
        c.m_on_data_cb(std::span<const std::byte>{c.m_recv_frame});
}

}

#endif
