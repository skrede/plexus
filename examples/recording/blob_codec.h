#ifndef HPP_GUARD_EXAMPLES_RECORDING_BLOB_CODEC_H
#define HPP_GUARD_EXAMPLES_RECORDING_BLOB_CODEC_H

#include "plexus/expected.h"
#include "plexus/wire_bytes.h"
#include "plexus/typed_codec.h"

#include <span>
#include <memory>
#include <vector>
#include <cstddef>
#include <utility>
#include <system_error>

struct opaque_blob // a finished byte blob — plexus's store sees only opaque bytes
{
    std::vector<std::byte> bytes;
};

struct blob_codec
{
    using value_type = opaque_blob;

    plexus::wire_bytes<> encode(const opaque_blob &b) const
    {
        auto owner = std::make_shared<std::vector<std::byte>>(b.bytes);
        std::span<const std::byte> view{owner->data(), owner->size()};
        return {view, std::move(owner)};
    }

    plexus::expected<void, std::error_code> decode(std::span<const std::byte>, opaque_blob &) const
    {
        return {};
    }

    plexus::type_identity type_info() const { return {0x0BACED01u, "opaque_blob"}; }
};

#endif
