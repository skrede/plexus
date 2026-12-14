#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_UPGRADE_BRIDGE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_UPGRADE_BRIDGE_H

#include "plexus/io/detail/pending_ops.h"

#include "plexus/io/companion_event.h"
#include "plexus/io/upgrade_channel.h"
#include "plexus/io/demand_transition.h"
#include "plexus/io/message_forwarder.h"
#include "plexus/io/upgrade_coordinator.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string_view>
#include <system_error>

namespace plexus::io::detail {

// Carries the upgrade coordinator's traffic to and from the forwarder and the sessions, and times its re-attempts.
template<typename Policy, typename Directory>
class upgrade_bridge
{
    using channel_type = typename Policy::byte_channel_type;

public:
    using coordinator_type = upgrade_coordinator<Directory, channel_type>;

    // The relay replaces the demand edge with one that also propagates it, so it installs after the plain edge.
    template<typename Relay>
    upgrade_bridge(typename Policy::executor_type executor, pending_ops &ops, message_forwarder<Policy> &messages, Directory &directory, Relay &relay)
            : m_ops(ops)
            , m_coordinator(directory)
            , m_timer(executor)
    {
        messages.events().on_demand_transition([&c = m_coordinator](std::string_view node_name, std::string_view fqn, demand_transition dir, demand_role role)
                                               { c.on_edge(node_name, fqn, dir, role); });
        install_companion(messages, directory);
        m_coordinator.set_retry_scheduler([this](std::chrono::milliseconds delay) { schedule_retry(delay); });
        relay.install(m_coordinator);
    }

    upgrade_bridge(const upgrade_bridge &)            = delete;
    upgrade_bridge &operator=(const upgrade_bridge &) = delete;

    void cancel_retry()
    {
        m_timer.cancel();
    }

    coordinator_type &coordinator() noexcept
    {
        return m_coordinator;
    }

    const coordinator_type &coordinator() const noexcept
    {
        return m_coordinator;
    }

private:
    pending_ops &m_ops;
    coordinator_type m_coordinator;
    typename Policy::timer_type m_timer;

    // The re-attempts share one timer whose every wait is one operation of the engine; a closing engine arms no wait, and
    // a wait that completes once it is closing re-attempts nothing.
    void schedule_retry(std::chrono::milliseconds delay)
    {
        if(m_ops.closing())
            return;
        m_timer.expires_after(delay);
        m_ops.begin();
        m_timer.async_wait(
                [&ops = m_ops, &coordinator = m_coordinator](std::error_code ec)
                {
                    ops.end();
                    if(!ec && !ops.closing())
                        coordinator.on_retry_due();
                });
    }

    // A peer's word about a lane reaches the coordinator, and the coordinator's answers leave through that peer's session,
    // which carries them only once complete. A lane's channel leaves the forwarder before the coordinator destroys it.
    void install_companion(message_forwarder<Policy> &messages, Directory &directory)
    {
        coordinator_type &c = m_coordinator;
        messages.egress().on_companion(
                {.event_cb  = [&c](std::string_view node_name, std::string_view fqn, companion_event event, reader_claim reader) { c.on_companion(node_name, fqn, event, reader); },
                 .switch_cb = [&c](std::string_view node_name, std::string_view fqn, std::uint64_t first) { c.on_switch(node_name, fqn, first); },
                 .place_cb  = [&c](std::string_view fqn, reader_claim reader) { return c.place(fqn, reader); },
                 .offer_cb  = [&c](std::string_view node_name, std::string_view fqn) { return c.offer_for(node_name, fqn); },
                 .lane_cb   = [&c](std::string_view fqn) { return c.lane_for(fqn); }});
        messages.egress().on_companion_route([&c](std::string_view node_name, std::string_view fqn, std::size_t bytes) { return c.companion_for(node_name, fqn, bytes); });
        c.on_lane_released([&messages](channel_type &channel) { messages.forget_channel(channel); });
        c.on_companion_send(
                [&messages, &directory](std::string_view node_name, std::string_view fqn, companion_event event, reader_claim reader)
                {
                    const auto *session = directory.session_for_name(node_name);
                    if(session != nullptr && session->status().is_complete())
                        messages.send_companion(session->status().msg_peer(), fqn, event, reader);
                });
    }
};

}

#endif
