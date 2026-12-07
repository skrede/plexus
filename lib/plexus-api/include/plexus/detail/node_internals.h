#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_INTERNALS_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_INTERNALS_H

#include "plexus/detail/compat.h"
#include "plexus/detail/affinity_check.h"

#include "plexus/node_id.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/observer.h"
#include "plexus/io/message_info.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/observation_events.h"

#include <span>
#include <chrono>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::detail {

// native_key is the process-local C++ type witness (the address of a per-T inline constant); a null
// native_key marks a bytes-only subscription with no object entry.
struct object_entry
{
    const void *native_key{};
    plexus::detail::move_only_function<void(const io::object_carrier &, const io::message_info &)> dispatch;
};

struct subscription
{
    std::string fqn;
    io::subscriber_qos qos;
    // std::nullopt = undeclared type, stored so a late-discovered peer gets the typed demand fanned
    // with the gate intact.
    std::optional<std::uint64_t> type_id;
    // Owned: the demand fanned to a late-discovered peer outlives whatever named the type.
    std::string type_name;
    plexus::detail::move_only_function<void(std::span<const std::byte>, const io::message_info &)> cb;
    object_entry obj{};
};

// A member of a multiplexing transport the caller composed itself is reached through for_each_member.
template<typename Transport>
void apply_dial_timeout(Transport &t, std::chrono::nanoseconds timeout)
{
    if constexpr(requires { t.set_dial_timeout(timeout); })
        t.set_dial_timeout(timeout);
    else if constexpr(requires { t.for_each_member([](auto &) {}); })
        t.for_each_member([timeout](auto &m) { apply_dial_timeout(m, timeout); });
}

template<typename Transport>
void apply_handshake_timeout(Transport &t, std::chrono::nanoseconds timeout)
{
    if constexpr(requires { t.set_handshake_timeout(timeout); })
        t.set_handshake_timeout(timeout);
    else if constexpr(requires { t.for_each_member([](auto &) {}); })
        t.for_each_member([timeout](auto &m) { apply_handshake_timeout(m, timeout); });
}

// A peer-ready edge re-fans every standing demand toward that peer; remember_demand dedups per
// (peer, fqn), so the re-fan is idempotent. The fan-out runs posted on the borrowed executor, so
// this bookkeeping needs no locking.
template<typename Node>
struct peer_watch : io::observer
{
    Node &owner;
    plexus::detail::move_only_function<void(const plexus::node_id &)> fan_demands_cb;

    peer_watch(Node &n, plexus::detail::move_only_function<void(const plexus::node_id &)> fan_demands)
            : owner(n)
            , fan_demands_cb(std::move(fan_demands))
    {
    }

    void on_peer_ready(const plexus::node_id &id, std::string_view, io::peer_kind) override
    {
        fan_demands_cb(id);
    }

    // The constructor posts the node's creation edge, so the thread that first runs the executor claims it here even
    // when no callback ever touches the node.
    void on_participant(const io::participant_event &ev) override
    {
        if(ev.edge == io::participant_edge::created)
            check_affinity<typename Node::policy_type>(owner.executor(), "created edge");
    }
};

}

#endif
