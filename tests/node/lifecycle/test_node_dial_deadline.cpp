#include "test_node_close_common.h"

#include "plexus/node.h"
#include "plexus/node_options.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"

#include "plexus/inproc/inproc_transport.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <vector>
#include <cstdint>
#include <optional>

using namespace node_close_fixture;

namespace {

// Answers no dial of its own accord and has no deadline, so only the node's can end one.
struct unanswering_transport : inproc_transport<>
{
    unanswering_transport(inproc_executor<> &ex, inproc_bus<> &bus)
            : inproc_transport<>(ex, bus)
            , dials(0)
            , cancels(0)
            , unanswered()
    {
    }

    void dial(const endpoint &, plexus::io::dial_token token = {})
    {
        ++dials;
        unanswered.push_back(token);
    }

    void cancel_dial(const endpoint &ep, plexus::io::dial_token token = {})
    {
        ++cancels;
        if(std::erase(unanswered, token) > 0)
            this->post([this, ep, token] { this->report_dial_failed(ep, plexus::io::io_error::operation_aborted, token); });
    }

    std::int32_t dials;
    std::int32_t cancels;
    std::vector<plexus::io::dial_token> unanswered;
};

constexpr std::chrono::milliseconds k_timeout{20};
constexpr std::chrono::milliseconds k_margin{5000};

struct stuck_dial
{
    explicit stuck_dial(std::chrono::nanoseconds dial_timeout)
            : bus()
            , ex(bus)
            , transport(ex, bus)
            , disc()
            , node(ex, disc, make_id(0x0A), transport, options(dial_timeout))
    {
        node.dial({"inproc", "host-b:6000"});
    }

    static plexus::node_options options(std::chrono::nanoseconds dial_timeout)
    {
        auto opts         = make_opts();
        opts.dial_timeout = dial_timeout;
        return opts;
    }

    void step_until_dials(std::int32_t dials, std::chrono::milliseconds bound)
    {
        const auto until = std::chrono::steady_clock::now() + bound;
        while(transport.dials < dials && std::chrono::steady_clock::now() < until)
            ex.step();
    }

    inproc_bus<> bus;
    inproc_executor<> ex;
    unanswering_transport transport;
    counting_discovery disc;
    plexus::node<inproc_policy, unanswering_transport> node;
};

}

TEST_CASE("node dial_timeout ends a dial its transport never answers, and the node dials again", "[node][dial_deadline]")
{
    const auto start = std::chrono::steady_clock::now();
    stuck_dial stuck{k_timeout};
    stuck.step_until_dials(2, k_margin);
    CHECK(stuck.transport.dials == 2);
    CHECK(stuck.transport.cancels == 1);
    CHECK(std::chrono::steady_clock::now() - start >= k_timeout);
}

TEST_CASE("node dial_timeout of zero leaves a dial to its transport", "[node][dial_deadline]")
{
    stuck_dial stuck{std::chrono::nanoseconds::zero()};
    stuck.step_until_dials(2, k_timeout * 5);
    CHECK(stuck.transport.dials == 1);
    CHECK(stuck.transport.cancels == 0);
}
