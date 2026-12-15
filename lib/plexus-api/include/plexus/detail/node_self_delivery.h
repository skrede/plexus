#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_SELF_DELIVERY_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_SELF_DELIVERY_H

#include "plexus/detail/self_route.h"
#include "plexus/detail/local_presence.h"
#include "plexus/detail/node_subscriptions.h"
#include "plexus/detail/node_object_dispatch.h"

#include "plexus/node_id.h"

#include "plexus/io/message_info.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/process_loopback_channel.h"

#include "plexus/io/detail/pending_ops.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/frame_codec.h"

#include <span>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>
#include <type_traits>

namespace plexus::detail {

template<typename Policy, typename Engine, typename SameHost, bool Loopback, bool ShmCarrier>
class node_self_delivery
{
    using channel_type  = typename Engine::channel_type;
    using executor_type = typename Policy::executor_type;

    // A composed node's engine channel is the erased polymorphic_byte_channel, so its self channel is wrapped (bytes
    // lane only, no zero-copy self lane).
    static constexpr bool k_erased = Loopback && !std::is_same_v<channel_type, io::process_loopback_channel<Policy>>;

    using route_type = self_route<Policy, Engine, k_erased, ShmCarrier>;

public:
    node_self_delivery(executor_type executor, const std::string &service_name, Engine &engine, SameHost &same_host, const plexus::node_id &id, log::logger &logger,
                       io::detail::pending_ops &ops, node_object_dispatch &dispatch, const local_presence<Engine> &presence, const subscription_table &subscriptions)
            : m_engine(engine)
            , m_route(executor, service_name)
            , m_logger(logger)
            , m_same_host(same_host)
            , m_executor(executor)
            , m_id(id)
            , m_ops(ops)
            , m_dispatch(dispatch)
            , m_service_name(service_name)
            , m_presence(presence)
            , m_subscriptions(subscriptions)
    {
    }

    node_self_delivery(const node_self_delivery &)            = delete;
    node_self_delivery &operator=(const node_self_delivery &) = delete;

    route_type &route() noexcept
    {
        return m_route;
    }

    void install_loopback()
    {
        if constexpr(Loopback)
            m_route.bind([this](const io::object_carrier &carrier) { loopback_object(carrier); }, [this](std::span<const std::byte> framed) { loopback_bytes(framed); });
    }

    // The intra-node attach is a free registry entry, so it engages on every first subscribe; the shm self-ring mints
    // an OS region, so it engages only when a same-node publisher and subscriber coexist.
    void attach(std::string_view fqn, const io::subscriber_qos &qos, std::optional<std::uint64_t> type_id)
    {
        if constexpr(Loopback)
            m_engine.messages().attach_local(fqn, m_route.route(), m_service_name, qos, type_id);
        else if constexpr(ShmCarrier)
            sync_carrier(fqn);
    }

    void detach(std::string_view fqn)
    {
        if constexpr(Loopback)
            m_engine.messages().detach_local(fqn, m_route.route());
        else if constexpr(ShmCarrier)
            sync_carrier(fqn);
    }

    void sync_carrier(std::string_view fqn)
    {
        m_route.sync(m_engine, m_presence, m_subscriptions, fqn, [this](const std::string &key) { install_shm_carrier(key); });
    }

private:
    Engine &m_engine;
    route_type m_route;
    log::logger &m_logger;
    SameHost &m_same_host;
    executor_type m_executor;
    const plexus::node_id &m_id;
    io::detail::pending_ops &m_ops;
    node_object_dispatch &m_dispatch;
    const std::string &m_service_name;
    const local_presence<Engine> &m_presence;
    const subscription_table &m_subscriptions;

    // The carrier arrives addref'd by the channel's posted send_object and is released after this returns; a retired
    // subscriber is a safe no-op, since the dispatch re-scans the table.
    void loopback_object(const io::object_carrier &carrier)
    {
        const std::string_view fqn = m_engine.messages().registry().fqn_for(carrier.topic_hash);
        if(!fqn.empty())
            m_dispatch.deliver(fqn, carrier, m_logger);
    }

    void loopback_bytes(std::span<const std::byte> framed)
    {
        if constexpr(Loopback)
            deliver_framed(framed);
    }

    // The node's own subscriber reads its publisher's ring as one more consumer, so one write serves the node and every
    // co-host reader; its latched replay reaches the node alone, posted as one operation of the node.
    void install_shm_carrier(const std::string &fqn)
    {
        channel_type *lane = m_engine.upgrade().coordinator().hold_self(fqn);
        if(lane == nullptr)
            return;
        std::shared_ptr<void> reader = mint_reader(fqn);
        if(!reader)
            return m_engine.upgrade().coordinator().release_self(fqn);
        m_route.add_carrier(fqn, std::move(reader));
        auto replay = [this, fqn](std::span<const std::byte> framed)
        {
            if(m_ops.settled())
                return;
            m_ops.begin();
            Policy::post(m_executor,
                         [this, fqn, owned = std::vector<std::byte>(framed.begin(), framed.end())]
                         {
                             m_ops.end();
                             carrier_bytes(fqn, owned);
                         });
        };
        m_engine.messages().attach_local(fqn, *lane, m_service_name, m_subscriptions.qos_for(fqn), m_subscriptions.type_id_for(fqn), replay);
    }

    // Type-erased so the self-route holds one map value type, and resumed at its attach, since the node's own
    // subscriber receives no wire copy.
    std::shared_ptr<void> mint_reader(const std::string &fqn)
    {
        std::shared_ptr<void> reader;
        m_same_host.for_each_shm_member(
                [&](auto &m)
                {
                    auto held = m.mint_receive_companion(fqn, m.self_id(), [this, fqn] { m_route.teardown(m_engine, fqn); });
                    if(held)
                        held->resume([this, fqn](std::span<const std::byte> framed) { carrier_bytes(fqn, framed); });
                    reader = std::shared_ptr<void>{std::move(held)};
                });
        return reader;
    }

    // The topic's lane only gates the delivery and is never dereferenced.
    void carrier_bytes(std::string_view fqn, std::span<const std::byte> framed)
    {
        if constexpr(ShmCarrier)
        {
            if(m_engine.upgrade().coordinator().self_channel(fqn) != nullptr)
                deliver_framed(framed);
        }
    }

    // Bypasses the session-keyed intake, since a node has no session to itself.
    void deliver_framed(std::span<const std::byte> framed)
    {
        const auto hdr = wire::decode_header(framed);
        if(!hdr)
            return;
        const std::span<const std::byte> inner = framed.subspan(wire::header_size);
        const bool has_source_identity         = (hdr->flags & wire::k_flag_source_identity) != 0;
        io::message_info info{};
        info.from_intra_process = true;
        m_engine.messages().delivery().deliver(inner, info, m_id, has_source_identity,
                                               [this](std::string_view fqn, std::span<const std::byte> data, const io::message_info &mi) { m_dispatch.deliver(fqn, data, mi); });
    }
};

}

#endif
