#ifndef HPP_GUARD_TESTS_ORACLE_TRANSCRIPT_WRITER_H
#define HPP_GUARD_TESTS_ORACLE_TRANSCRIPT_WRITER_H

#include "plexus/node_id.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"
#include "plexus/wire/forwarded_frame.h"

#include "plexus/testing/test_clock.h"

#include <span>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <concepts>
#include <optional>
#include <algorithm>
#include <string_view>
#include <type_traits>

namespace oracle {

// Rewrites every frame header's timestamp to zero through the codec itself, so the mask never assumes the field's
// offset. A forwarded frame carries a header-on inner frame, whose wall-clock stamp is masked the same way.
inline void mask_timestamps(std::span<std::byte> frame)
{
    std::optional<plexus::wire::frame_header> hdr = plexus::wire::decode_header(frame);
    if(!hdr)
        return;
    hdr->timestamp_ns  = 0;
    const auto encoded = plexus::wire::encode_header(*hdr);
    std::copy(encoded.begin(), encoded.end(), frame.begin());

    constexpr std::size_t inner_at = plexus::wire::header_size + plexus::wire::detail::forwarded_frame_preamble_size + sizeof(std::uint32_t);
    if(hdr->type == plexus::wire::msg_type::forwarded && frame.size() > inner_at)
        mask_timestamps(frame.subspan(inner_at));
}

inline std::string hex(std::span<const std::byte> bytes)
{
    constexpr std::string_view digits = "0123456789abcdef";
    std::string out;
    out.reserve(bytes.size() * 2);
    for(const std::byte b : bytes)
    {
        out += digits[std::to_integer<std::uint8_t>(b) >> 4];
        out += digits[std::to_integer<std::uint8_t>(b) & 0x0f];
    }
    return out;
}

// Lines are appended in the order the single-threaded executor runs the callbacks, so two events at one virtual
// instant keep their executor-turn order. Node ids are written as first-seen ordinals.
class transcript_writer
{
public:
    transcript_writer()
            : m_lines(0)
            , m_text()
            , m_ids()
    {
    }

    template<typename... Parts>
    void line(const Parts &...parts)
    {
        (append(parts), ...);
        m_text += '\n';
        ++m_lines;
    }

    void step(std::string_view name)
    {
        line("== ", name, " @", test_clock_ns());
    }

    std::string id(const plexus::node_id &node)
    {
        auto it = std::find(m_ids.begin(), m_ids.end(), node);
        if(it == m_ids.end())
            it = m_ids.insert(m_ids.end(), node);
        return "#" + std::to_string(it - m_ids.begin());
    }

    std::string masked_frame(std::span<const std::byte> bytes) const
    {
        std::vector<std::byte> copy(bytes.begin(), bytes.end());
        mask_timestamps(copy);
        return hex(copy);
    }

    const std::string &text() const noexcept
    {
        return m_text;
    }

    std::size_t lines() const noexcept
    {
        return m_lines;
    }

private:
    std::size_t m_lines;
    std::string m_text;
    std::vector<plexus::node_id> m_ids;

    static std::int64_t test_clock_ns() noexcept
    {
        return plexus::testing::test_clock::now().time_since_epoch().count();
    }

    void append(std::string_view part)
    {
        m_text += part;
    }

    template<std::integral T>
    void append(T value)
    {
        m_text += std::to_string(value);
    }

    template<typename E>
        requires std::is_enum_v<E>
    void append(E value)
    {
        append(static_cast<std::int64_t>(value));
    }
};

}

#endif
