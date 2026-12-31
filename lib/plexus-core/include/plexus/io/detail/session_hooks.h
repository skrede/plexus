#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_HOOKS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_HOOKS_H

#include "plexus/io/detail/drop_event.h"

#include "plexus/io/io_error.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/message_info.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/security_event.h"
#include "plexus/io/lifecycle_event.h"

#include "plexus/wire/subscribe.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include <span>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

namespace plexus::io::detail {

inline bool is_refusal(wire::subscribe_status status)
{
    return status == wire::subscribe_status::type_mismatch || status == wire::subscribe_status::incompatible_qos || status == wire::subscribe_status::source_identity_incompatible ||
            status == wire::subscribe_status::type_undeclared || status == wire::subscribe_status::unacknowledged;
}

class session_hooks
{
public:
    template<typename OnMessage>
    void on_message(OnMessage on_message)
    {
        m_on_message_cb = std::move(on_message);
    }

    template<typename OnMessageWithInfo>
    void on_message_with_info(OnMessageWithInfo cb)
    {
        m_on_message_with_info_cb = std::move(cb);
    }

    void on_message_route(plexus::detail::move_only_function<void(std::string_view, std::span<const std::byte>, const message_info &)> cb)
    {
        m_on_message_route_cb = std::move(cb);
    }

    void on_object_route(plexus::detail::move_only_function<void(std::string_view, const object_carrier &)> cb)
    {
        m_on_object_route_cb = std::move(cb);
    }

    void on_transport_drop(plexus::detail::move_only_function<void(io_error)> cb)
    {
        m_on_drop_cb = std::move(cb);
    }

    void on_lifecycle(plexus::detail::move_only_function<void(const lifecycle_event &)> cb)
    {
        m_on_lifecycle_cb = std::move(cb);
    }

    void on_stamp_seen(plexus::detail::move_only_function<void(const node_id &)> cb)
    {
        m_on_stamp_seen_cb = std::move(cb);
    }

    void on_decline_seen(plexus::detail::move_only_function<void(const node_id &, bool)> cb)
    {
        m_on_decline_seen_cb = std::move(cb);
    }

    void on_security(plexus::detail::move_only_function<void(const security_event &)> cb)
    {
        m_on_security_cb = std::move(cb);
    }

    void on_subscribe_refused(plexus::detail::move_only_function<void(std::uint64_t, wire::subscribe_status)> cb)
    {
        m_on_subscribe_refused_cb = std::move(cb);
    }

    void on_subscribe_degraded(plexus::detail::move_only_function<void(std::uint64_t, std::uint8_t)> cb)
    {
        m_on_subscribe_degraded_cb = std::move(cb);
    }

    void on_frame_dropped(plexus::detail::move_only_function<void(const drop_event &)> cb)
    {
        m_on_frame_dropped_cb = std::move(cb);
    }

    // Asked at completion, or once a held session's keys confirm, before the connect edge: false demotes this session as
    // the loser of a duplicate.
    void on_admit_complete(plexus::detail::move_only_function<bool(const node_id &, peer_kind)> cb)
    {
        m_admit_complete_cb = std::move(cb);
    }

    void surface_subscribe_outcome(const wire::subscribe_response &resp)
    {
        if(is_refusal(resp.status))
        {
            if(m_on_subscribe_refused_cb)
                m_on_subscribe_refused_cb(resp.topic_hash, resp.status);
        }
        else if(resp.status == wire::subscribe_status::subscribed_degraded)
        {
            if(m_on_subscribe_degraded_cb)
                m_on_subscribe_degraded_cb(resp.topic_hash, resp.degraded_flags);
        }
    }

    // A per-session seam wins when set; otherwise the node-shared route delivers. None set = silent drop.
    template<typename Result, typename Stamp, typename Deliver>
    Result deliver_to_sink(Stamp &&stamp, Deliver &&deliver)
    {
        if(m_on_message_with_info_cb)
            return deliver(stamp(), [this](std::string_view fqn, std::span<const std::byte> data, const message_info &mi) { m_on_message_with_info_cb(fqn, data, mi); });
        if(m_on_message_cb)
            return deliver(message_info{}, [this](std::string_view fqn, std::span<const std::byte> data, const message_info &) { m_on_message_cb(fqn, data); });
        if(m_on_message_route_cb)
            return deliver(stamp(), [this](std::string_view fqn, std::span<const std::byte> data, const message_info &mi) { m_on_message_route_cb(fqn, data, mi); });
        return deliver(message_info{}, [](std::string_view, std::span<const std::byte>, const message_info &) {});
    }

    void fire_object_route(std::string_view fqn, const object_carrier &c)
    {
        if(m_on_object_route_cb)
            m_on_object_route_cb(fqn, c);
    }

    void fire_stamp_seen(const node_id &peer)
    {
        if(m_on_stamp_seen_cb)
            m_on_stamp_seen_cb(peer);
    }

    void fire_decline_seen(const node_id &peer, bool declines)
    {
        if(m_on_decline_seen_cb)
            m_on_decline_seen_cb(peer, declines);
    }

    bool admit_refused(const node_id &peer, peer_kind kind)
    {
        return m_admit_complete_cb && !m_admit_complete_cb(peer, kind);
    }

    void fire_transport_drop(io_error e)
    {
        if(m_on_drop_cb)
            m_on_drop_cb(e);
    }

    void fire_security(const security_event &ev)
    {
        if(m_on_security_cb)
            m_on_security_cb(ev);
    }

    // The event is built only when a hook is set, since building it can allocate.
    template<typename MakeEvent>
    void fire_frame_dropped(MakeEvent &&make_event)
    {
        if(m_on_frame_dropped_cb)
            m_on_frame_dropped_cb(make_event());
    }

    template<typename MakeEvent>
    void fire_lifecycle(MakeEvent &&make_event)
    {
        if(m_on_lifecycle_cb)
            m_on_lifecycle_cb(make_event());
    }

private:
    plexus::detail::move_only_function<void(io_error)> m_on_drop_cb;
    plexus::detail::move_only_function<void(const node_id &)> m_on_stamp_seen_cb;
    plexus::detail::move_only_function<void(const security_event &)> m_on_security_cb;
    plexus::detail::move_only_function<void(const drop_event &)> m_on_frame_dropped_cb;
    plexus::detail::move_only_function<void(const lifecycle_event &)> m_on_lifecycle_cb;
    plexus::detail::move_only_function<void(const node_id &, bool)> m_on_decline_seen_cb;
    plexus::detail::move_only_function<bool(const node_id &, peer_kind)> m_admit_complete_cb;
    plexus::detail::move_only_function<void(std::uint64_t, std::uint8_t)> m_on_subscribe_degraded_cb;
    plexus::detail::move_only_function<void(std::string_view, std::span<const std::byte>)> m_on_message_cb;
    plexus::detail::move_only_function<void(std::string_view, const object_carrier &)> m_on_object_route_cb;
    plexus::detail::move_only_function<void(std::uint64_t, wire::subscribe_status)> m_on_subscribe_refused_cb;
    plexus::detail::move_only_function<void(std::string_view, std::span<const std::byte>, const message_info &)> m_on_message_route_cb;
    plexus::detail::move_only_function<void(std::string_view, std::span<const std::byte>, const message_info &)> m_on_message_with_info_cb;
};

}

#endif
