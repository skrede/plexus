#ifndef HPP_GUARD_PLEXUS_IO_RECORDING_DETAIL_RECORD_FRAME_H
#define HPP_GUARD_PLEXUS_IO_RECORDING_DETAIL_RECORD_FRAME_H

#include "plexus/wire/crc32c.h"
#include "plexus/wire/cursor.h"

#include <span>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace plexus::io::recording::detail {

inline std::span<const std::byte> as_bytes(std::string_view s) noexcept
{
    return {reinterpret_cast<const std::byte *>(s.data()), s.size()};
}

inline void blob(wire::writer &w, std::span<const std::byte> b) noexcept
{
    w.varint(b.size());
    w.bytes(b);
}

// Appends the CRC-32C over the [category][fields] at the buffer front and returns the [body][crc]
// payload. This is the recover-validated unit: the scan recomputes the CRC over the payload minus
// its trailing 4 bytes.
inline std::span<const std::byte> seal_in(std::vector<std::byte> &buf, std::size_t body_len)
{
    const std::uint32_t crc = wire::crc32c({buf.data(), body_len});
    wire::writer cw{{buf.data() + body_len, sizeof(std::uint32_t)}};
    cw.u32(crc);
    return {buf.data(), body_len + sizeof(std::uint32_t)};
}

// Entry is type_schema_entry, which this header cannot name: the writer that declares it includes this one.
template<typename Entry>
void write_schema(wire::writer &w, std::span<const Entry> schema)
{
    w.varint(schema.size());
    for(const Entry &e : schema)
    {
        w.varint(e.type_id);
        blob(w, as_bytes(e.type_name));
        blob(w, as_bytes(e.message_encoding));
        blob(w, as_bytes(e.schema_name));
        blob(w, as_bytes(e.schema_encoding));
        blob(w, e.schema_data);
    }
}

}

#endif
