#ifndef HPP_GUARD_TESTS_NODE_DISCOVERY_TEST_KNOWN_PEER_PRUNING_COMMON_H
#define HPP_GUARD_TESTS_NODE_DISCOVERY_TEST_KNOWN_PEER_PRUNING_COMMON_H

#include "plexus/node.h"
#include "plexus/node_options.h"

#include "plexus/io/node_name.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/discovery.h"
#include "plexus/discovery/contact_card.h"

#include "plexus/testing/inspect.h"

#include <chrono>
#include <string>
#include <thread>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <algorithm>
#include <string_view>

namespace known_peer_pruning_fixture {

using namespace std::chrono_literals;

using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_transport;
using plexus::discovery::service_info;

using inproc_node = plexus::node<inproc_policy, inproc_transport<>>;

// Cards and goodbyes reach the node only when a case sends them.
class scripted_discovery final : public plexus::discovery::discovery
{
public:
    bool advertise(const service_info &) override
    {
        return true;
    }

    void browse(const resolved_callback &on_resolved) override
    {
        m_resolved_cb = on_resolved;
    }

    void stop() override
    {
    }

    void on_withdrawn(const withdrawn_callback &on_withdrawn) override
    {
        m_withdrawn_cb = on_withdrawn;
    }

    void announce(const service_info &card)
    {
        m_resolved_cb(card);
    }

    void goodbye(const service_info &card)
    {
        m_withdrawn_cb(card);
    }

private:
    resolved_callback m_resolved_cb;
    withdrawn_callback m_withdrawn_cb;
};

inline plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

// Nothing listens on the card's endpoint, so the peer is known by card alone.
inline service_info card_of(const plexus::node_id &id)
{
    return service_info{"peer", plexus::io::endpoint{"", "host-b"}, {{"node_id", plexus::discovery::detail::hex_encode(id)}, {"plexus/inproc/port", "6000"}}};
}

inline plexus::node_options make_opts()
{
    plexus::node_options opts;
    opts.reconnect                = plexus::io::reconnect_options{50ms, 2000ms, std::nullopt, std::nullopt};
    opts.redial_seed              = 0xC0FFEEu;
    opts.liveliness.awareness_ttl = 300ms;
    return opts;
}

template<typename Pred>
bool run_until(inproc_executor<> &ex, Pred pred, std::chrono::milliseconds bound)
{
    const auto deadline = std::chrono::steady_clock::now() + bound;
    for(ex.drain(); !pred() && std::chrono::steady_clock::now() < deadline; ex.drain())
        std::this_thread::sleep_for(5ms);
    return pred();
}

inline bool remembers(inproc_node &n, const plexus::node_id &peer, std::string_view fqn)
{
    return std::ranges::any_of(plexus::testing::inspect(n).engine().messages().demand().remembered_topics(plexus::io::node_name_of(peer)), [&](const auto &d) { return d.fqn == fqn; });
}

struct host
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    inproc_transport<> ta{ex, bus};
    inproc_transport<> tb{ex, bus};
    scripted_discovery da;
    scripted_discovery db;
    plexus::node_id id_a{make_id(0x0A)};
    plexus::node_id id_b{make_id(0x0B)};
    inproc_node a{ex, da, id_a, ta, make_opts()};

    bool a_sees_b() const
    {
        return plexus::testing::inspect(a).engine().sessions().directory().is_connected(id_b);
    }
};

}

#endif
