#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/node_name.h"
#include "plexus/io/procedure_forwarder.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/rpc_frame.h"
#include "plexus/wire/rpc_status.h"
#include "plexus/wire/close_cause.h"

#include "plexus/testing/inline_verbs.h"

#include "plexus/policy.h"
#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include "support/race_timer.h"

#include <catch2/catch_test_macros.hpp>

#include <catch2/generators/catch_generators.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <utility>
#include <system_error>

namespace {

namespace io   = plexus::io;
namespace wire = plexus::wire;
using plexus::testing::race_timer;
using plexus::testing::race_executor;

// Takes a frame in two halves, as a datagram channel splits one, and runs the hook once between them.
class splitting_channel
{
public:
    explicit splitting_channel(race_executor &)
            : halfway_cb()
            , got()
    {
    }

    splitting_channel(race_executor &executor, std::error_code &)
            : splitting_channel(executor)
    {
    }

    void send(std::span<const std::byte> frame)
    {
        const auto half = frame.size() / 2;
        std::vector<std::byte> taken(frame.begin(), frame.begin() + static_cast<std::ptrdiff_t>(half));
        if(auto hook = std::exchange(halfway_cb, nullptr))
            hook();
        taken.insert(taken.end(), frame.begin() + static_cast<std::ptrdiff_t>(half), frame.end());
        got.push_back(std::move(taken));
    }

    void close()
    {
    }

    io::endpoint remote_endpoint() const
    {
        return {};
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)>)
    {
    }

    void on_closed(plexus::detail::move_only_function<void()>)
    {
    }

    void on_error(plexus::detail::move_only_function<void(io::io_error)>)
    {
    }

    void on_protocol_close(plexus::detail::move_only_function<void(wire::close_cause)>)
    {
    }

    plexus::detail::move_only_function<void()> halfway_cb;
    std::vector<std::vector<std::byte>> got;
};

struct splitting_policy : plexus::testing::inline_verbs<race_executor &>
{
    using byte_channel_type = splitting_channel;
    using timer_type        = race_timer;
    using byte_owner        = std::shared_ptr<const void>;
};

static_assert(plexus::Policy<splitting_policy>);

using forwarder = io::procedure_forwarder<splitting_policy>;

const plexus::node_id k_far{std::byte{0x0c}};

struct nested_calls
{
    nested_calls()
            : executor()
            , logger()
            , channel(executor)
            , calls(executor, std::chrono::hours(1), logger)
            , peer{channel, "peer"}
    {
        calls.on_forward_rpc(
                [this](const plexus::node_id &, std::span<const std::byte> frame)
                {
                    channel.send(frame);
                    return true;
                });
    }

    void call(const std::vector<std::byte> &param, bool forwarded)
    {
        if(forwarded)
            calls.forward_call(k_far, "svc", param, [](wire::rpc_status, std::span<const std::byte>) {});
        else
            calls.call(peer, "svc", param, [](wire::rpc_status, std::span<const std::byte>) {});
    }

    std::vector<std::byte> param_of(std::size_t frame) const
    {
        const auto inner   = std::span<const std::byte>{channel.got.at(frame)}.subspan(wire::header_size);
        const auto decoded = wire::decode_rpc_request(inner);
        REQUIRE(decoded);
        return {decoded->param_data.begin(), decoded->param_data.end()};
    }

    race_executor executor;
    plexus::log::null_logger logger;
    splitting_channel channel;
    forwarder calls;
    forwarder::peer peer;
};

}

TEST_CASE("procedure nested send: a call made while another's frame is being sent leaves both frames whole", "[procedure][nested_send]")
{
    const bool outer_forwarded = GENERATE(false, true);
    const bool inner_forwarded = GENERATE(false, true);
    const std::size_t nested   = GENERATE(std::size_t{100}, std::size_t{1000}, std::size_t{100000});
    CAPTURE(outer_forwarded, inner_forwarded, nested);
    const std::vector<std::byte> outer(1000, std::byte{0x11});
    const std::vector<std::byte> inner(nested, std::byte{0x22});
    nested_calls n;
    n.channel.halfway_cb = [&] { n.call(inner, inner_forwarded); };

    n.call(outer, outer_forwarded);
    REQUIRE(n.channel.got.size() == 2);
    CHECK(n.param_of(0) == inner);
    CHECK(n.param_of(1) == outer);

    n.call(outer, outer_forwarded);
    REQUIRE(n.channel.got.size() == 3);
    CHECK(n.param_of(2) == outer);
}
