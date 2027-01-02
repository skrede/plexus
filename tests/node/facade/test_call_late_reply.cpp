#include "test_call_family_common.h"

#include "plexus/call_error.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <system_error>

using namespace call_family_fixture;

namespace {

using result_t = plexus::expected<reply_t, std::error_code>;

// B keeps the reply of every request and answers when the test asks it to.
struct late_provider
{
    late_provider()
            : n()
            , kept()
            , answers()
            , failures()
            , proc(n.b, "rpc", [this](std::span<const std::byte>, inproc_procedure::reply_fn &reply) { kept.push_back(std::move(reply)); })
            , call(n.a, "rpc")
    {
        n.connect();
    }

    void request()
    {
        call.call(as_bytes("x"),
                  [this](const result_t &r)
                  {
                      if(r)
                          answers.push_back(to_string(r->bytes));
                      else
                          failures.push_back(r.error());
                  });
        n.drive();
    }

    void answer(std::size_t i, const std::string &bytes)
    {
        kept.at(i)(plexus::wire::rpc_status::success, as_bytes(bytes));
        n.drive();
    }

    void lose_requester()
    {
        plexus::testing::inspect(n.a).engine().sessions().directory().session_for(n.id_b)->tear_down();
        n.drive();
        REQUIRE(failures == std::vector<std::error_code>{plexus::make_error_code(plexus::call_errc::peer_disconnected)});
    }

    net n;
    std::vector<inproc_procedure::reply_fn> kept;
    std::vector<std::string> answers;
    std::vector<std::error_code> failures;
    inproc_procedure proc;
    inproc_caller call;
};

}

TEST_CASE("call family: a reply kept beyond its request answers the caller", "[node][call]")
{
    late_provider f;
    f.request();
    f.request();
    REQUIRE(f.kept.size() == 2);

    f.answer(1, "second");
    f.answer(0, "first");
    CHECK(f.answers == std::vector<std::string>{"second", "first"});
}

TEST_CASE("call family: a reply given after the caller's session is gone reaches nobody", "[node][call]")
{
    late_provider f;
    f.request();
    REQUIRE(f.kept.size() == 1);
    f.lose_requester();

    f.answer(0, "late");
    CHECK(f.answers.empty());
    CHECK(f.failures.size() == 1);
}

TEST_CASE("call family: a reply given after the caller came back leaves its new call alone", "[node][call]")
{
    late_provider f;
    f.request();
    f.lose_requester();
    plexus::testing::inspect(f.n.a).engine().sessions().registry().driver_for(f.n.id_b).start();
    f.n.drive();
    f.request();
    REQUIRE(f.kept.size() == 2);

    f.answer(0, "late");
    CHECK(f.answers.empty());
    f.answer(1, "fresh");
    CHECK(f.answers == std::vector<std::string>{"fresh"});
}

TEST_CASE("call family: a reply given after the provider's node closed is dropped", "[node][call]")
{
    late_provider f;
    f.request();
    REQUIRE(f.kept.size() == 1);
    f.n.b.close();
    f.n.drive();

    f.answer(0, "late");
    CHECK(f.answers.empty());
    CHECK(f.failures.size() == 1);
}
