#ifndef HPP_GUARD_PLEXUS_DETAIL_SUBSCRIBER_CALLBACK_H
#define HPP_GUARD_PLEXUS_DETAIL_SUBSCRIBER_CALLBACK_H

#include "plexus/detail/compat.h"

#include "plexus/typed_codec.h"

#include "plexus/io/message_info.h"
#include "plexus/io/endpoint_seam.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/subscriber_qos.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <functional>
#include <string_view>
#include <type_traits>
#include <system_error>

namespace plexus::detail {

// The arity is resolved once here (the cold path) so the hot demux fans a uniform signature with no
// per-frame branch.
template<typename Cb>
plexus::detail::move_only_function<void(std::span<const std::byte>, const io::message_info &)> adapt_bytes_callback(Cb cb)
{
    if constexpr(std::is_invocable_v<Cb &, std::span<const std::byte>, const io::message_info &>)
        return [cb = std::move(cb)](std::span<const std::byte> bytes, const io::message_info &info) mutable { cb(bytes, info); };
    else
        return [cb = std::move(cb)](std::span<const std::byte> bytes, const io::message_info &) mutable { cb(bytes); };
}

template<typename ValueType, typename Cb>
plexus::detail::move_only_function<void(const ValueType &, const io::message_info &)> adapt_typed_callback(Cb cb)
{
    if constexpr(std::is_invocable_v<Cb &, const ValueType &, const io::message_info &>)
        return [cb = std::move(cb)](const ValueType &v, const io::message_info &info) mutable { cb(v, info); };
    else
        return [cb = std::move(cb)](const ValueType &v, const io::message_info &) mutable { cb(v); };
}

// The heap-stable decode state the node's adapters reference by raw pointer. slot is reused
// per-handle, so there is no per-message allocation.
template<typename Codec, typename ValueType, typename TypedCallback>
struct subscriber_state
{
    Codec codec;
    TypedCallback callback;
    std::optional<std::function<void(std::span<const std::byte>, std::error_code)>> on_failure;
    ValueType slot;
    std::size_t decode_failed;

    subscriber_state(Codec c, TypedCallback cb, std::optional<std::function<void(std::span<const std::byte>, std::error_code)>> fail)
            : codec(std::move(c))
            , callback(std::move(cb))
            , on_failure(std::move(fail))
            , slot{}
            , decode_failed{}
    {
    }

    // A decode failure drops — never a partial T, never a teardown.
    void on_bytes(std::span<const std::byte> bytes, const io::message_info &info)
    {
        auto decoded = codec.decode(bytes, slot);
        if(decoded.has_value())
        {
            callback(slot, info);
            return;
        }
        ++decode_failed;
        if(on_failure)
            (*on_failure)(bytes, decoded.error());
    }

    // The demux has already native-key-matched, so the carrier's slot holds a T.
    void on_object(const io::object_carrier &carrier, const io::message_info &info)
    {
        callback(*static_cast<const ValueType *>(carrier.slot->object), info);
    }
};

// One registration carries both a bytes decode adapter and a process-tier object-dispatch entry
// bound to the heap-stable state, so retire is atomic. The state outlives the adapters: the handle
// retires them before freeing the block.
template<typename State>
std::uint64_t register_typed(const io::endpoint_seam &seam, std::string_view fqn, const io::subscriber_qos &qos, State *st, const type_identity &identity, const void *native_key,
                             std::optional<io::topic_capture_rule> capture)
{
    auto bytes_adapter           = [st](std::span<const std::byte> bytes, const io::message_info &info) { st->on_bytes(bytes, info); };
    io::object_dispatch dispatch = [st](const io::object_carrier &carrier, const io::message_info &info) { st->on_object(carrier, info); };
    return seam.register_subscriber(seam.ctx, fqn, qos, std::move(bytes_adapter), identity.type_id, identity.type_name, native_key, std::move(dispatch), capture);
}

}

#endif
