#include "test_pending_dial_registry_common.h"

#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"

#include "plexus/detail/compat.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>
#include <utility>

using namespace pending_dial_registry_fixture;
using plexus::io::dial_token;
using plexus::io::io_error;

namespace {

constexpr dial_token k_first{1, 1};
constexpr dial_token k_second{2, 1};

using report     = std::pair<io_error, dial_token>;
using token_sink = plexus::detail::move_only_function<void(const plexus::io::endpoint &, io_error, dial_token)>;

struct token_rig
{
    token_rig()
            : executor()
            , log()
            , reports()
            , reg()
    {
    }

    contract_channel *dial(dial_token token)
    {
        auto channel = make_channel(executor, log);
        auto *raw    = channel.get();
        reg.insert(raw, std::move(channel), dial_target(), token);
        return raw;
    }

    token_sink recorder()
    {
        return [this](const plexus::io::endpoint &, io_error e, dial_token token) { reports.emplace_back(e, token); };
    }

    fifo_executor executor;
    event_log log;
    std::vector<report> reports;
    registry reg;
};

}

TEST_CASE("dial token: a cancel ends the one of two dials to an endpoint that carries its token", "[io][dial_token]")
{
    token_rig r;
    auto sink     = r.recorder();
    auto *first   = r.dial(k_first);
    auto *second  = r.dial(k_second);
    auto canceled = std::vector<contract_channel *>{};

    r.reg.cancel(dial_target(), k_first, sink, [&canceled](contract_channel *raw) { canceled.push_back(raw); });
    r.executor.drain();
    CHECK(canceled == std::vector{first});
    CHECK(r.reports == std::vector{report{io_error::operation_aborted, k_first}});
    CHECK_FALSE(r.reg.is_pending(first));
    CHECK(r.reg.is_pending(second));

    r.reg.cancel(dial_target(), k_first, sink, [](contract_channel *) {});
    r.executor.drain();
    CHECK(r.reports.size() == 1);
    CHECK(r.reg.is_pending(second));
}

TEST_CASE("dial token: a cancel spares a dial elsewhere that carries its token", "[io][dial_token]")
{
    token_rig r;
    auto sink = r.recorder();
    auto *raw = r.dial(k_first);

    r.reg.cancel({"tcp", "127.0.0.1:8"}, k_first, sink, [](contract_channel *) {});
    r.executor.drain();
    CHECK(r.reports.empty());
    CHECK(r.reg.is_pending(raw));
}

TEST_CASE("dial token: a cancel without a token ends every untokened dial to the endpoint and no other", "[io][dial_token]")
{
    token_rig r;
    auto sink   = r.recorder();
    auto *plain = r.dial({});
    auto *also  = r.dial({});
    auto *named = r.dial(k_first);

    r.reg.cancel(dial_target(), sink, [](contract_channel *) {});
    r.executor.drain();
    CHECK(r.reports == std::vector{report{io_error::operation_aborted, {}}, report{io_error::operation_aborted, {}}});
    CHECK_FALSE(r.reg.is_pending(plain));
    CHECK_FALSE(r.reg.is_pending(also));
    CHECK(r.reg.is_pending(named));
}

TEST_CASE("dial token: the registry names a pending dial's token and gives the empty one for any other channel", "[io][dial_token]")
{
    token_rig r;
    auto *raw = r.dial(k_second);
    CHECK(r.reg.token_of(raw) == k_second);

    const auto resolved = r.reg.resolve(raw);
    CHECK(r.reg.token_of(raw) == dial_token{});
    CHECK(r.reg.token_of(nullptr) == dial_token{});
}

TEST_CASE("dial token: a registry that retires its dials reports each under its own token", "[io][dial_token]")
{
    token_rig r;
    auto sink = r.recorder();
    r.dial(k_first);
    r.reg.retire_all(sink);
    r.executor.drain();
    CHECK(r.reports == std::vector{report{io_error::operation_aborted, k_first}});
}
