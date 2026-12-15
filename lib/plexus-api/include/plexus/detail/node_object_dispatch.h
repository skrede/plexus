#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_OBJECT_DISPATCH_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_OBJECT_DISPATCH_H

#include "plexus/detail/node_subscriptions.h"

#include "plexus/io/message_info.h"
#include "plexus/io/object_carrier.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame_codec.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace plexus::detail {

class node_object_dispatch
{
public:
    explicit node_object_dispatch(subscription_table &subscriptions) noexcept
            : m_mismatches(0)
            , m_subscriptions(subscriptions)
    {
    }

    node_object_dispatch(const node_object_dispatch &)            = delete;
    node_object_dispatch &operator=(const node_object_dispatch &) = delete;

    // Installed in the node's constructor turn, before any session is built, so every session delivers through both.
    template<typename Engine>
    void install(Engine &engine, log::logger &logger)
    {
        engine.sessions().on_message_route([this](std::string_view fqn, std::span<const std::byte> bytes, const io::message_info &info) { deliver(fqn, bytes, info); });
        engine.sessions().on_object_route([this, &logger](std::string_view fqn, const io::object_carrier &carrier) { deliver(fqn, carrier, logger); });
    }

    void deliver(std::string_view fqn, std::span<const std::byte> bytes, const io::message_info &info)
    {
        subscription_table::dispatch_guard guard{m_subscriptions};
        for(auto &[rid, sub] : m_subscriptions.entries())
            if(sub.fqn == fqn && !m_subscriptions.pending_removed(rid))
                sub.cb(bytes, info);
    }

    // A native_key MATCH dispatches the concrete T for the callback's duration only (the session
    // releases the slot right after); a MISMATCH is counted and warn-and-dropped, never a cast.
    void deliver(std::string_view fqn, const io::object_carrier &carrier, log::logger &logger)
    {
        subscription_table::dispatch_guard guard{m_subscriptions};

        std::uint64_t reception = 0;
        bool reception_read     = false;

        for(auto &[rid, sub] : m_subscriptions.entries())
        {
            if(sub.fqn != fqn || sub.obj.native_key == nullptr || m_subscriptions.pending_removed(rid))
                continue;
            if(sub.obj.native_key != carrier.native_key)
            {
                ++m_mismatches;
                logger.warn("plexus: node object_native_key_mismatch");
                continue;
            }
            sub.obj.dispatch(carrier, info_for(sub, carrier, reception, reception_read));
        }
    }

    std::size_t mismatches() const noexcept
    {
        return m_mismatches;
    }

private:
    std::size_t m_mismatches;
    subscription_table &m_subscriptions;

    // The receive clock is read once, on first need, and shared across the fan; a subscriber wanting no info gets 0.
    static io::message_info info_for(const subscription &sub, const io::object_carrier &carrier, std::uint64_t &reception, bool &reception_read)
    {
        io::message_info info{};
        info.publication_sequence = carrier.sequence;
        info.from_intra_process   = true;
        if(sub.qos.wants_message_info)
        {
            if(!reception_read)
            {
                reception      = wire::now_timestamp_ns();
                reception_read = true;
            }
            info.source_timestamp    = carrier.source_timestamp;
            info.reception_timestamp = reception;
        }
        return info;
    }
};

}

#endif
