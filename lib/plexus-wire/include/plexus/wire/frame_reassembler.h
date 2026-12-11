#ifndef HPP_GUARD_PLEXUS_WIRE_FRAME_REASSEMBLER_H
#define HPP_GUARD_PLEXUS_WIRE_FRAME_REASSEMBLER_H

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"
#include "plexus/wire/shared_bytes.h"

#include <span>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>
#include <optional>

namespace plexus::wire {

struct complete_frame
{
    frame_header header;
    // The whole frame, its encoded header first, in one owner, so the receive seam delivers it without prepending
    // the header again.
    shared_bytes payload;
};

enum class feed_error : uint8_t
{
    none,
    invalid_magic,
    payload_too_large,
    buffer_overflow,
    no_progress
};

struct feed_result
{
    std::vector<complete_frame> frames;
    feed_error error{feed_error::none};
};

class frame_reassembler
{
    enum class state : uint8_t
    {
        reading_header,
        reading_payload
    };

public:
    explicit frame_reassembler(std::size_t max_payload_size = k_max_reassembler_payload_bytes, std::size_t buffered_bytes_cap = k_max_reassembler_payload_bytes + header_size)
            : m_state{state::reading_header}
            , m_max_payload_size{max_payload_size}
            , m_buffered_bytes_cap{buffered_bytes_cap}
            , m_consumed{0}
            , m_pending_header{}
            , m_buffer{}
    {
    }

    feed_result feed(std::span<const std::byte> data)
    {
        compact();
        m_buffer.insert(m_buffer.end(), data.begin(), data.end());

        feed_result result;
        if(live_bytes() > m_buffered_bytes_cap)
        {
            fail(result, feed_error::buffer_overflow);
            return result;
        }

        bool progressed = true;
        while(progressed)
            progressed = m_state == state::reading_header ? read_header(result) : read_payload(result);
        return result;
    }

    void reset()
    {
        m_buffer.clear();
        m_consumed       = 0;
        m_state          = state::reading_header;
        m_pending_header = {};
    }

    std::size_t buffered_bytes() const
    {
        return live_bytes();
    }

    bool frame_in_progress() const
    {
        return m_state == state::reading_payload || live_bytes() != 0;
    }

    // nullopt until a header is decoded, so the no-progress timer keys off the declared size, not buffered bytes.
    std::optional<std::size_t> pending_payload_len() const
    {
        if(m_state == state::reading_payload)
            return m_pending_header.payload_len;
        return std::nullopt;
    }

private:
    state m_state;
    std::size_t m_max_payload_size;
    std::size_t m_buffered_bytes_cap;
    std::size_t m_consumed;
    frame_header m_pending_header;
    std::vector<std::byte> m_buffer;

    std::size_t live_bytes() const
    {
        return m_buffer.size() - m_consumed;
    }

    bool fail(feed_result &result, feed_error error)
    {
        result.error = error;
        reset();
        return false;
    }

    // An oversized declared length is rejected here, before any of its payload is awaited.
    bool read_header(feed_result &result)
    {
        auto remaining = std::span<const std::byte>{m_buffer}.subspan(m_consumed);
        if(remaining.size() < header_size)
            return false;

        auto hdr = decode_header(remaining);
        if(!hdr)
            return fail(result, feed_error::invalid_magic);
        if(hdr->payload_len > m_max_payload_size)
            return fail(result, feed_error::payload_too_large);

        m_pending_header = *hdr;
        m_consumed += header_size;
        m_state = state::reading_payload;
        return true;
    }

    bool read_payload(feed_result &result)
    {
        auto remaining = std::span<const std::byte>{m_buffer}.subspan(m_consumed);
        if(remaining.size() < m_pending_header.payload_len)
            return false;

        auto payload_span = remaining.subspan(0, m_pending_header.payload_len);
        std::vector<std::byte> framed(header_size + m_pending_header.payload_len);
        auto header_bytes = encode_header(m_pending_header);
        writer{std::span<std::byte>{framed}}.bytes(header_bytes);
        if(!payload_span.empty())
            std::memcpy(framed.data() + header_size, payload_span.data(), payload_span.size());

        result.frames.push_back(complete_frame{.header = m_pending_header, .payload = shared_bytes{std::move(framed)}});
        m_consumed += m_pending_header.payload_len;
        m_state = state::reading_header;
        return true;
    }

    // Reclaim the consumed prefix once it dominates the buffer, amortizing the front erase
    // across feeds instead of an O(n) tail memmove on every frame boundary.
    void compact()
    {
        if(m_consumed != 0 && m_consumed >= m_buffer.size() - m_consumed)
        {
            m_buffer.erase(m_buffer.begin(), m_buffer.begin() + static_cast<std::ptrdiff_t>(m_consumed));
            m_consumed = 0;
        }
    }
};

}

#endif
