#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SUBSCRIPTION_EVENTS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SUBSCRIPTION_EVENTS_H

#include "plexus/io/qos_rxo.h"
#include "plexus/io/subscriber_qos.h"
#include "plexus/io/demand_transition.h"
#include "plexus/io/observation_events.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io::detail {

class subscription_events
{
public:
    subscription_events()
            : m_on_qos_change_cb()
            , m_on_demand_transition_cb()
    {
    }

    subscription_events(const subscription_events &)            = delete;
    subscription_events &operator=(const subscription_events &) = delete;

    void on_qos_change(plexus::detail::move_only_function<void(const qos_change_event &)> hook)
    {
        m_on_qos_change_cb = std::move(hook);
    }

    void on_demand_transition(plexus::detail::move_only_function<void(std::string_view, std::string_view, demand_transition, demand_role)> hook)
    {
        m_on_demand_transition_cb = std::move(hook);
    }

    void emit_demand_transition(std::string_view node_name, std::string_view fqn, demand_transition dir, demand_role role)
    {
        if(m_on_demand_transition_cb)
            m_on_demand_transition_cb(node_name, fqn, dir, role);
    }

    void emit_qos_change(qos_edge edge, std::uint64_t hash, const subscriber_qos &requested, rxo_verdict verdict, std::optional<std::uint64_t> type_id)
    {
        if(m_on_qos_change_cb)
            m_on_qos_change_cb(qos_change_event{.edge = edge, .topic_hash = hash, .peer = node_id{}, .requested = requested, .verdict = verdict, .type_id = type_id});
    }

private:
    plexus::detail::move_only_function<void(const qos_change_event &)> m_on_qos_change_cb;
    plexus::detail::move_only_function<void(std::string_view, std::string_view, demand_transition, demand_role)> m_on_demand_transition_cb;
};

}

#endif
