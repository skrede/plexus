#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_TOPIC_PUBLISHER_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_TOPIC_PUBLISHER_H

#include "plexus/io/detail/topic_fan.h"
#include "plexus/io/detail/latch_history.h"

#include "plexus/io/message_info.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/observation_events.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/topic_qos.h"
#include "plexus/wire_bytes.h"

#include "plexus/detail/compat.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/data_frame.h"
#include "plexus/wire/topic_hash.h"
#include "plexus/wire/frame_codec.h"

#include <span>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io::detail {

inline wire_bytes<> frame_owned(const wire::frame_header &fhdr, const wire::unidirectional_header &uhdr, std::span<const std::byte> payload, std::optional<std::uint64_t> counter)
{
    auto buf = std::make_shared<std::vector<std::byte>>();
    wire::encode_unidirectional_frame_into(*buf, fhdr, uhdr, payload, counter);
    std::span<const std::byte> view{*buf};
    return wire_bytes<>{view, std::shared_ptr<const void>{std::move(buf)}};
}

inline wire_bytes<> frame_object(const object_carrier &carrier, std::uint64_t hash, std::optional<std::uint64_t> counter, std::uint64_t session_id, std::span<const std::byte> bytes)
{
    wire::unidirectional_header uhdr{.source = wire::endpoint_source_type::publisher, .sequence = carrier.sequence, .topic_hash = hash};
    wire::frame_header fhdr{.type         = wire::msg_type::unidirectional,
                            .flags        = counter ? wire::k_flag_source_identity : std::uint8_t{0},
                            .session_id   = session_id,
                            .timestamp_ns = carrier.source_timestamp,
                            .payload_len  = 0};
    return frame_owned(fhdr, uhdr, bytes, counter);
}

template<typename Policy>
class topic_publisher
{
    using channel_type  = typename Policy::byte_channel_type;
    using endpoint_type = subscription_endpoint<channel_type>;

public:
    topic_publisher(endpoint_type &endpoint, topic_fan<Policy> &fan, latch_history<Policy> &latch)
            : m_fan(fan)
            , m_endpoint(endpoint)
            , m_latch(latch)
            , m_capture_wants_payload_cb()
            , m_on_published_cb()
    {
    }

    topic_publisher(const topic_publisher &)            = delete;
    topic_publisher &operator=(const topic_publisher &) = delete;

    void publish(std::string_view fqn, std::span<const std::byte> payload, std::uint64_t session_id = 0)
    {
        auto hash           = wire::fqn_topic_hash(fqn);
        const auto *topic   = m_endpoint.registry().entry_for(hash);
        const auto *subs    = topic != nullptr && !topic->subscribers.empty() ? &topic->subscribers : nullptr;
        const topic_qos qos = topic != nullptr ? topic->qos : topic_qos{};
        if(subs == nullptr && !qos.latch)
            return;

        const std::optional<std::uint64_t> counter = topic->emit_source_identity ? topic->endpoint_counter : std::nullopt;
        message_info pub_info{};
        const wire_bytes<> framed = frame_publish(hash, payload, counter, session_id, pub_info);
        const message_view bare   = bare_of(framed, counter);
        emit_published(hash, fqn, bare);

        if(subs != nullptr)
            m_fan.fan_published(*subs, hash, fqn, qos, framed, bare, pub_info);
        m_latch.retain_if_latched(hash, qos, framed);
    }

    template<typename EncodeFn>
    void publish_object(std::string_view fqn, object_carrier carrier, EncodeFn &&encode, std::uint64_t session_id = 0)
    {
        auto hash           = wire::fqn_topic_hash(fqn);
        const auto *topic   = m_endpoint.registry().entry_for(hash);
        const auto *subs    = topic != nullptr && !topic->subscribers.empty() ? &topic->subscribers : nullptr;
        const topic_qos qos = topic != nullptr ? topic->qos : topic_qos{};
        const bool latched  = qos.latch;

        carrier.topic_hash = hash;
        carrier.sequence   = m_endpoint.next_sequence();
        if(carrier.source_timestamp == 0 && (topic == nullptr || topic->any_subscriber_wants_info))
            carrier.source_timestamp = wire::now_timestamp_ns();

        wire_bytes<> framed;
        bool encoded                               = false;
        const std::optional<std::uint64_t> counter = topic != nullptr && topic->emit_source_identity ? topic->endpoint_counter : std::nullopt;
        const auto encode_once                     = [&]
        {
            if(encoded)
                return;
            encoded = true;
            framed  = detail::frame_object(carrier, hash, counter, session_id, std::forward<EncodeFn>(encode)());
        };

        const bool capture_payload = m_capture_wants_payload_cb && m_capture_wants_payload_cb(hash);
        const message_info obj_info{.publication_sequence = carrier.sequence, .source_timestamp = carrier.source_timestamp};
        if(capture_payload)
            encode_once();

        const message_view bare = capture_payload ? bare_of(framed, counter) : message_view{};
        emit_published(hash, fqn, bare);

        if(subs != nullptr)
            m_fan.fan_object(*subs, hash, fqn, qos, carrier, framed, bare, obj_info, encode_once);

        if(latched)
        {
            encode_once();
            m_latch.retain_if_latched(hash, qos, framed);
        }

        release(carrier);
    }

    void on_published(plexus::detail::move_only_function<void(std::uint64_t, std::string_view, const message_view &)> hook)
    {
        m_on_published_cb = std::move(hook);
    }

    void set_capture_wants_payload(plexus::detail::move_only_function<bool(std::uint64_t)> hook)
    {
        m_capture_wants_payload_cb = std::move(hook);
    }

private:
    topic_fan<Policy> &m_fan;
    endpoint_type &m_endpoint;
    latch_history<Policy> &m_latch;
    plexus::detail::move_only_function<bool(std::uint64_t)> m_capture_wants_payload_cb;
    plexus::detail::move_only_function<void(std::uint64_t, std::string_view, const message_view &)> m_on_published_cb;

    wire_bytes<> frame_publish(std::uint64_t hash, std::span<const std::byte> payload, std::optional<std::uint64_t> counter, std::uint64_t session_id, message_info &pub_info)
    {
        wire::unidirectional_header uhdr{.source = wire::endpoint_source_type::publisher, .sequence = m_endpoint.next_sequence(), .topic_hash = hash};
        wire::frame_header fhdr{.type         = wire::msg_type::unidirectional,
                                .flags        = counter ? wire::k_flag_source_identity : std::uint8_t{0},
                                .session_id   = session_id,
                                .timestamp_ns = wire::now_timestamp_ns(),
                                .payload_len  = 0};
        pub_info.publication_sequence = uhdr.sequence;
        pub_info.source_timestamp     = fhdr.timestamp_ns;
        return frame_owned(fhdr, uhdr, payload, counter);
    }

    static message_view bare_of(const wire_bytes<> &framed, std::optional<std::uint64_t> counter)
    {
        const std::size_t prefix              = wire::header_size + wire::unidirectional_header_size + (counter ? wire::varint_size(*counter) : 0);
        const std::span<const std::byte> view = static_cast<std::span<const std::byte>>(framed);
        return message_view{view.subspan(prefix), framed.owner()};
    }

    void emit_published(std::uint64_t hash, std::string_view fqn, const message_view &view)
    {
        if(m_on_published_cb)
            m_on_published_cb(hash, fqn, view);
    }
};

}

#endif
