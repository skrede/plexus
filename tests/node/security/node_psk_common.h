#ifndef HPP_GUARD_TESTS_NODE_SECURITY_NODE_PSK_COMMON_H
#define HPP_GUARD_TESTS_NODE_SECURITY_NODE_PSK_COMMON_H

#include "test_tap_channel.h"

#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/crypto/psk_credentials.h"

#include "plexus/io/observer.h"
#include "plexus/io/peer_kind.h"
#include "plexus/io/security_event.h"
#include "plexus/io/reconnect_options.h"

#include "plexus/io/security/attach_facts.h"
#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/attach_credentials.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/inspect.h"

#include <array>
#include <chrono>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <algorithm>
#include <string_view>

namespace node_psk_fixture {

using plexus::io::security_kind;
using plexus::crypto::psk_credentials;
using plexus::io::security::keyed_psk;
using plexus::io::security::attach_credentials;

inline plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

inline keyed_psk make_key(std::uint8_t id, std::uint8_t material)
{
    keyed_psk key{};
    key.key_id[0] = std::byte{id};
    key.material.assign(32, std::byte{material});
    return key;
}

inline psk_credentials make_credentials(std::vector<keyed_psk> keys, std::uint8_t own_id)
{
    std::array<std::byte, plexus::io::security::k_key_id_len> own{};
    own[0] = std::byte{own_id};
    return psk_credentials{std::move(keys), own};
}

// One shared key, so two nodes built from the same seed attach to each other.
inline psk_credentials make_credentials(std::uint8_t seed)
{
    return make_credentials({make_key(seed, seed)}, seed);
}

inline plexus::node_options psk_opts(const attach_credentials *creds)
{
    plexus::node_options opts;
    opts.reconnect   = plexus::io::reconnect_options{std::chrono::milliseconds(50), std::chrono::milliseconds(2000), std::nullopt, std::nullopt};
    opts.redial_seed = 0x5EA1u;
    opts.security    = creds;
    return opts;
}

struct security_log final : plexus::io::observer
{
    std::int32_t connected;
    std::vector<security_kind> kinds;

    security_log()
            : connected(0)
            , kinds()
    {
    }

    void on_peer_connected(const plexus::node_id &, std::string_view, plexus::io::peer_kind) override
    {
        ++connected;
    }

    void on_security(const plexus::io::security_event &event) override
    {
        kinds.push_back(event.kind);
    }

    bool saw(security_kind kind) const
    {
        return std::ranges::find(kinds, kind) != kinds.end();
    }
};

template<typename NodeA, typename NodeB = NodeA>
struct psk_link
{
    security_log log_a;
    security_log log_b;
    plexus::discovery::static_discovery disc_a;
    plexus::discovery::static_discovery disc_b;
    NodeA a;
    NodeB b;

    template<typename Executor, typename TransportA, typename TransportB>
    psk_link(Executor &ex, TransportA &ta, TransportB &tb, const plexus::node_options &opts_a, const plexus::node_options &opts_b)
            : log_a()
            , log_b()
            , disc_a({})
            , disc_b({})
            , a(ex, disc_a, make_id(0x0a), ta, opts_a)
            , b(ex, disc_b, make_id(0x0b), tb, opts_b)
    {
        tapped().clear();
        plexus::testing::inspect(a).engine().observation().fanout().add(log_a);
        plexus::testing::inspect(b).engine().observation().fanout().add(log_b);
    }

    bool connected() const noexcept
    {
        return log_a.connected > 0 && log_b.connected > 0;
    }

    bool any_connected() const noexcept
    {
        return log_a.connected > 0 || log_b.connected > 0;
    }

    bool quiet() const noexcept
    {
        return log_a.kinds.empty() && log_b.kinds.empty();
    }
};

// Node a listens and node b dials it, so the pair holds one session.
template<typename LayerA, typename LayerB = LayerA>
struct inproc_rig
{
    plexus::inproc::inproc_bus<> bus;
    plexus::inproc::inproc_executor<> ex;
    plexus::inproc::inproc_transport<> ta;
    plexus::inproc::inproc_transport<> tb;
    LayerA la;
    LayerB lb;
    psk_link<typename LayerA::node_type, typename LayerB::node_type> link;

    inproc_rig(const plexus::node_options &opts_a, const plexus::node_options &opts_b)
            : bus()
            , ex(bus)
            , ta(ex, bus)
            , tb(ex, bus)
            , la(ta)
            , lb(tb)
            , link(ex, la.outer, lb.outer, opts_a, opts_b)
    {
        link.a.listen({"inproc", "host-a:5000"});
        link.b.dial({"inproc", "host-a:5000"});
    }
};

}

#endif
