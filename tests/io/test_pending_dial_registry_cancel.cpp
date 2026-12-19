#include "test_pending_dial_registry_common.h"

#include "plexus/io/io_error.h"

#include <set>

using namespace pending_dial_registry_fixture;

namespace {

dial_failed_sink log_timeouts(event_log &log)
{
    return [&log](const plexus::io::endpoint &target, plexus::io::io_error e) { log.push_back((e == plexus::io::io_error::timed_out ? "timed_out " : "other ") + target.address); };
}

}

TEST_CASE("pending_dial_registry cancel settles each pending dial to the endpoint once and leaves a dial elsewhere pending", "[io][pending_dial_registry]")
{
    fifo_executor executor;
    event_log log;
    dial_failed_sink sink = log_timeouts(log);
    registry reg;
    auto first       = make_channel(executor, log);
    auto second      = make_channel(executor, log);
    auto other       = make_channel(executor, log);
    auto *raw_first  = first.get();
    auto *raw_second = second.get();
    auto *raw_other  = other.get();
    reg.insert(raw_first, std::move(first), dial_target());
    reg.insert(raw_second, std::move(second), dial_target());
    reg.insert(raw_other, std::move(other), {"tcp", "127.0.0.1:8"});

    std::set<contract_channel *> visited;
    reg.cancel(dial_target(), sink,
               [&visited, &log](contract_channel *raw)
               {
                   visited.insert(raw);
                   log.push_back("canceled");
               });
    REQUIRE(visited == std::set<contract_channel *>{raw_first, raw_second});
    REQUIRE(reg.pending_size() == 1);
    REQUIRE(reg.is_pending(raw_other));
    REQUIRE(reg.retiring_size() == 2);
    REQUIRE(log == event_log{"canceled", "canceled"});

    executor.drain();
    REQUIRE(reg.retiring_size() == 0);
    REQUIRE(reg.pending_size() == 1);
    REQUIRE(log == event_log{"canceled", "canceled", "closed", "destroyed", "timed_out 127.0.0.1:7", "closed", "destroyed", "timed_out 127.0.0.1:7"});
}

TEST_CASE("pending_dial_registry cancel of an endpoint with no pending dial reports nothing and changes no size", "[io][pending_dial_registry]")
{
    fifo_executor executor;
    event_log log;
    dial_failed_sink sink = log_timeouts(log);
    registry reg;
    auto settled      = make_channel(executor, log);
    auto other        = make_channel(executor, log);
    auto *raw_settled = settled.get();
    auto *raw_other   = other.get();
    reg.insert(raw_settled, std::move(settled), dial_target());
    reg.insert(raw_other, std::move(other), {"tcp", "127.0.0.1:8"});
    auto resolved = reg.resolve(raw_settled);

    reg.cancel(dial_target(), sink, [&log](contract_channel *) { log.push_back("canceled"); });
    REQUIRE(reg.pending_size() == 1);
    REQUIRE(reg.retiring_size() == 0);

    executor.drain();
    REQUIRE(resolved.get() == raw_settled);
    REQUIRE(reg.pending_size() == 1);
    REQUIRE(reg.retiring_size() == 0);
    REQUIRE(log.empty());
}

TEST_CASE("pending_dial_registry cancel reports a dial timed_out inside its own close notification after its late completion, and its later resolve and fail stay silent",
          "[io][pending_dial_registry]")
{
    fifo_executor executor;
    event_log log;
    dial_failed_sink sink = log_timeouts(log);
    registry reg;
    auto ch   = make_channel(executor, log);
    auto *raw = ch.get();
    ch->start_operation();
    reg.insert(raw, std::move(ch), dial_target());

    reg.cancel(dial_target(), sink, [&log](contract_channel *) { log.push_back("canceled"); });
    REQUIRE(reg.resolve(raw) == nullptr);
    reg.fail(raw);
    REQUIRE_FALSE(reg.is_pending(raw));
    REQUIRE(reg.retiring_size() == 1);
    REQUIRE(log == event_log{"canceled"});

    executor.drain();
    REQUIRE(reg.retiring_size() == 0);
    REQUIRE(log == event_log{"canceled", "operation", "closed", "destroyed", "timed_out 127.0.0.1:7"});
}
