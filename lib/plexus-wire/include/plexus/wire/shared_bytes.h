#ifndef HPP_GUARD_PLEXUS_WIRE_SHARED_BYTES_H
#define HPP_GUARD_PLEXUS_WIRE_SHARED_BYTES_H

#include <span>
#include <memory>
#include <vector>
#include <cstddef>
#include <utility>
#include <algorithm>

namespace plexus::wire {

// Held behind a shared_ptr so the receive seam hands the consumer an owning handle without a copy. Converts
// implicitly to std::span so the wire::decode_* call sites take it unchanged.
class shared_bytes
{
public:
    shared_bytes() = default;

    // Implicit by design: an unambiguous ownership transfer of an owning byte vector.
    shared_bytes(std::vector<std::byte> bytes)
            : m_owner(std::make_shared<const std::vector<std::byte>>(std::move(bytes)))
    {
    }

    const std::byte *data() const noexcept
    {
        return m_owner ? m_owner->data() : nullptr;
    }

    std::size_t size() const noexcept
    {
        return m_owner ? m_owner->size() : 0u;
    }

    bool empty() const noexcept
    {
        return size() == 0u;
    }

    const std::byte *begin() const noexcept
    {
        return data();
    }

    const std::byte *end() const noexcept
    {
        return data() + size();
    }

    operator std::span<const std::byte>() const noexcept
    {
        return {data(), size()};
    }

    // Type-erased so the receive seam can bind a wire_bytes view to it.
    std::shared_ptr<const void> owner() const noexcept
    {
        return m_owner;
    }

    friend bool operator==(const shared_bytes &a, std::span<const std::byte> b) noexcept
    {
        return std::ranges::equal(std::span<const std::byte>(a), b);
    }

private:
    std::shared_ptr<const std::vector<std::byte>> m_owner;
};

}

#endif
