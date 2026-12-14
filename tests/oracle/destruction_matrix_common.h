#ifndef HPP_GUARD_TESTS_ORACLE_DESTRUCTION_MATRIX_COMMON_H
#define HPP_GUARD_TESTS_ORACLE_DESTRUCTION_MATRIX_COMMON_H

#include "oracle_policy.h"
#include "oracle_station.h"
#include "destruction_probe.h"

#include "plexus/node.h"
#include "plexus/caller.h"
#include "plexus/policy.h"
#include "plexus/procedure.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"
#include "plexus/node_options.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/message_info.h"

#include "plexus/wire/rpc_status.h"

#include "plexus/discovery/static_discovery.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <deque>
#include <chrono>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace destruction {

using oracle::test_clock;
using oracle::oracle_env;

using matrix_node  = plexus::node<oracle::oracle_policy, oracle::inner_transport>;
using matrix_relay = plexus::node<plexus::relay<oracle::oracle_policy>, oracle::inner_transport>;

inline plexus::node_options matrix_options(std::uint8_t seed)
{
    plexus::node_options opts;
    opts.reconnect   = plexus::io::reconnect_options{std::chrono::milliseconds(50), std::chrono::milliseconds(400), std::nullopt, std::nullopt};
    opts.redial_seed = seed;
    return opts;
}

// One node with its transport and the app handles that borrow it. The probe precedes the node so it outlives it, and
// the handles follow the node so the default destruction order drops them first, as their lifetime contract requires.
template<typename Node>
class station
{
public:
    station(oracle_env &env, std::uint8_t seed, std::string_view address)
            : m_live()
            , m_observer(m_live)
            , m_disc({})
            , m_endpoint{"inproc", std::string{address}}
            , m_transport(std::in_place, env.ex, env.bus)
            , m_node(std::in_place, env.ex, m_disc, oracle::node_id_of(seed), *m_transport, matrix_options(seed))
            , m_subs()
            , m_callers()
            , m_procedures()
            , m_publishers()
    {
        plexus::testing::inspect(*m_node).engine().observation().fanout().add(m_observer);
        m_node->listen(m_endpoint);
    }

    station(const station &)            = delete;
    station &operator=(const station &) = delete;

    Node &node() noexcept
    {
        return *m_node;
    }

    liveness &live() noexcept
    {
        return m_live;
    }

    const plexus::io::endpoint &endpoint() const noexcept
    {
        return m_endpoint;
    }

    template<typename Then = void (*)()>
    void subscribe(std::string_view fqn, Then then = [] {})
    {
        m_subs.emplace_back(*m_node, fqn,
                            [&live = m_live, then](std::span<const std::byte>, const plexus::io::message_info &) mutable
                            {
                                live.hit();
                                ++live.delivered;
                                then();
                            });
    }

    plexus::publisher<> &publisher(std::string_view fqn)
    {
        return m_publishers.emplace_back(*m_node, fqn);
    }

    // An unanswered procedure leaves its caller's request pending until the caller's deadline.
    void serve(std::string_view fqn, bool answer)
    {
        m_procedures.emplace_back(*m_node, fqn,
                                  [&live = m_live, answer](std::span<const std::byte> param, plexus::procedure<>::reply_fn &reply)
                                  {
                                      live.hit();
                                      ++live.served;
                                      if(answer)
                                          reply(plexus::wire::rpc_status::success, param);
                                  });
    }

    void call(std::string_view fqn, std::chrono::milliseconds deadline)
    {
        const std::byte request[] = {std::byte{0x2A}};
        m_callers.emplace_back(*m_node, fqn)
                .call(request, plexus::call_options{.deadline = deadline},
                      [&live = m_live](const auto &)
                      {
                          live.hit();
                          ++live.replies;
                      });
    }

    // A closed node may be destroyed once its on_closed ran, with the executor still running (plexus/node.h).
    void close_and_settle(oracle_env &env)
    {
        m_node->on_closed(
                [&live = m_live]
                {
                    live.hit();
                    live.closed = true;
                });
        m_node->close();
        env.ex.drain();
        REQUIRE(m_live.closed);
    }

    // Inside a callback the executor is already stepping, so the node is destroyed inside its own on_closed instead.
    template<typename Then>
    void close_then_destroy(Then then)
    {
        m_node->on_closed(
                [this, then]() mutable
                {
                    m_live.hit();
                    m_live.closed = true;
                    then();
                    destroy();
                });
        m_node->close();
    }

    void destroy()
    {
        m_publishers.clear();
        m_procedures.clear();
        m_callers.clear();
        m_subs.clear();
        m_node.reset();
        m_transport.reset();
        m_live.destroyed = true;
    }

private:
    liveness m_live;
    probe_observer m_observer;
    plexus::discovery::static_discovery m_disc;
    plexus::io::endpoint m_endpoint;
    std::optional<oracle::inner_transport> m_transport;
    std::optional<Node> m_node;
    std::deque<plexus::subscriber<>> m_subs;
    std::deque<plexus::caller<>> m_callers;
    std::deque<plexus::procedure<>> m_procedures;
    std::deque<plexus::publisher<>> m_publishers;
};

}

#endif
