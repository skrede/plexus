#ifndef HPP_GUARD_PLEXUS_IO_MESSAGE_FORWARDER_H
#define HPP_GUARD_PLEXUS_IO_MESSAGE_FORWARDER_H

#include "plexus/io/fragmentation.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/companion_event.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/subscription_endpoint.h"

#include "plexus/io/detail/topic_fan.h"
#include "plexus/io/detail/demand_book.h"
#include "plexus/io/detail/topic_egress.h"
#include "plexus/io/detail/latch_history.h"
#include "plexus/io/detail/forward_intake.h"
#include "plexus/io/detail/topic_delivery.h"
#include "plexus/io/detail/forwarder_hooks.h"
#include "plexus/io/detail/topic_publisher.h"
#include "plexus/io/detail/fanout_admission.h"
#include "plexus/io/detail/local_declarations.h"
#include "plexus/io/detail/forwarder_companion.h"
#include "plexus/io/detail/subscription_events.h"

#include "plexus/policy.h"
#include "plexus/topic_qos.h"

#include "plexus/log/logger.h"

#include "plexus/wire/topic_declaration.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace plexus::io {

template<typename Policy>
    requires plexus::Policy<Policy>
class message_forwarder
{
public:
    using channel_type  = typename Policy::byte_channel_type;
    using endpoint_type = subscription_endpoint<channel_type>;
    using peer          = typename endpoint_type::peer;

    explicit message_forwarder(log::logger &logger, std::size_t global_default = io::global_default_max_message_bytes);

    bool attach(const peer &p, std::string_view fqn, const subscriber_qos &qos = subscriber_qos{}, std::optional<std::uint64_t> type_id = std::nullopt, std::string_view type_name = {})
    {
        return m_demand.attach(p, fqn, qos, type_id, type_name);
    }

    // A self-route is a registry subscriber only: the self-channel never dials, so it sends no subscribe and records no
    // demand. The registry's dedup by channel makes a repeat attach a no-op.
    void attach_local(std::string_view fqn, channel_type &channel, std::string_view self_name, const subscriber_qos &qos = subscriber_qos{},
                      std::optional<std::uint64_t> type_id = std::nullopt);

    // A self-route over a channel other readers share takes its latched replay through replay, never the channel.
    template<typename Replay>
    void attach_local(std::string_view fqn, channel_type &channel, std::string_view self_name, const subscriber_qos &qos, std::optional<std::uint64_t> type_id, Replay &&replay);

    // The channel may still carry other topics or other readers, so its queued frames stay.
    void detach_local(std::string_view fqn, channel_type &channel);

    void declare(std::string_view fqn, topic_qos qos, std::optional<std::uint64_t> producer_type_id = std::nullopt, bool emit_source_identity = false,
                 std::string_view producer_type_name = {}, std::uint64_t schema_hint = 0);

    void send_declare(channel_type &channel, const wire::topic_declaration &td)
    {
        m_endpoint.send_declare(channel, td);
    }

    void send_peer_report(channel_type &channel, std::span<const std::byte> bytes)
    {
        m_endpoint.send_peer_report(channel, bytes);
    }

    void latch(std::string_view fqn);

    void detach_all(const peer &p);

    // A channel about to be destroyed leaves every record of it, its queued frames included.
    void forget_channel(channel_type &channel);

    void send_companion(const peer &p, std::string_view fqn, companion_event event, reader_claim reader)
    {
        detail::send_companion(m_endpoint, p.channel, fqn, event, reader);
    }

    std::optional<std::uint64_t> producer_type_id(std::uint64_t topic_hash) const
    {
        return m_endpoint.registry().producer_type_id(topic_hash);
    }

    detail::demand_book<Policy> &demand() noexcept
    {
        return m_demand;
    }

    const detail::demand_book<Policy> &demand() const noexcept
    {
        return m_demand;
    }

    const subscriber_registry<channel_type> &registry() const noexcept
    {
        return m_endpoint.registry();
    }

    detail::forward_intake &intake() noexcept
    {
        return m_intake;
    }

    detail::subscription_events &events() noexcept
    {
        return m_events;
    }

    detail::latch_history<Policy> &latch() noexcept
    {
        return m_latch;
    }

    detail::topic_egress<Policy> &egress() noexcept
    {
        return m_egress;
    }

    detail::topic_fan<Policy> &fan() noexcept
    {
        return m_fan;
    }

    const detail::topic_fan<Policy> &fan() const noexcept
    {
        return m_fan;
    }

    detail::topic_delivery<Policy> &delivery() noexcept
    {
        return m_delivery;
    }

    detail::topic_publisher<Policy> &publisher() noexcept
    {
        return m_publisher;
    }

    detail::fanout_admission<Policy> &admission() noexcept
    {
        return m_admission;
    }

    const detail::local_declarations &declarations() const noexcept
    {
        return m_local_declarations;
    }

    detail::forwarder_hooks<channel_type> &hooks() noexcept
    {
        return m_hooks;
    }

private:
    detail::forward_intake m_intake;
    endpoint_type m_endpoint;
    detail::subscription_events m_events;
    detail::demand_book<Policy> m_demand;
    detail::latch_history<Policy> m_latch;
    detail::topic_egress<Policy> m_egress;
    detail::topic_fan<Policy> m_fan;
    detail::topic_delivery<Policy> m_delivery;
    detail::topic_publisher<Policy> m_publisher;
    detail::fanout_admission<Policy> m_admission;
    detail::local_declarations m_local_declarations;
    detail::forwarder_hooks<channel_type> m_hooks;
};

}

#include "plexus/io/impl/message_forwarder.h"

#endif
