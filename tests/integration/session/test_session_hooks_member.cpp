#include "test_session_gate_common.h"

#include "plexus/io/peer_kind.h"
#include "plexus/io/message_info.h"
#include "plexus/io/object_carrier.h"

#include "plexus/io/detail/session_hooks.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/subscribe.h"

#include "plexus/node_id.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>
#include <string_view>
#include <type_traits>

using namespace session_gate_fixture;

namespace {

using hooks_type = plexus::io::detail::session_hooks;
using key_access = plexus::testing::inspection_access;

template<typename T>
concept surfaces_subscribe_outcome = requires(T &t, const wire::subscribe_response &resp) { t.surface_subscribe_outcome(resp); };

template<typename T>
concept delivers_to_sink = requires(T &t) { t.template deliver_to_sink<int>([] { return plexus::io::message_info{}; }, [](const plexus::io::message_info &, auto &&) { return 0; }); };

template<typename T>
concept fires_object_route = requires(T &t, const plexus::io::object_carrier &c) { t.fire_object_route(std::string_view{}, c); };

template<typename T>
concept fires_stamp_seen = requires(T &t, const plexus::node_id &id) { t.fire_stamp_seen(id); };

template<typename T>
concept fires_decline_seen = requires(T &t, const plexus::node_id &id) { t.fire_decline_seen(id, true); };

template<typename T>
concept asks_admit_refused = requires(T &t, const plexus::node_id &id) { t.admit_refused(id, plexus::io::peer_kind::accepted); };

template<typename T>
concept fires_any_hook = surfaces_subscribe_outcome<T> || delivers_to_sink<T> || fires_object_route<T> || fires_stamp_seen<T> || fires_decline_seen<T> || asks_admit_refused<T>;

template<typename T>
concept hooks_without_key = requires(T &t) { t.hooks(); };

template<typename T>
concept hooks_with_inspection_key = requires(T &t) { t.hooks(key_access::key()); };

static_assert(!std::is_base_of_v<hooks_type, session>);

static_assert(surfaces_subscribe_outcome<hooks_type> && delivers_to_sink<hooks_type> && fires_object_route<hooks_type>);
static_assert(fires_stamp_seen<hooks_type> && fires_decline_seen<hooks_type> && asks_admit_refused<hooks_type>);
static_assert(!fires_any_hook<session>);

static_assert(!hooks_without_key<session>);
static_assert(hooks_with_inspection_key<session>);

}

TEST_CASE("session hooks member: a hook set through the inspection seam fires on the session's heartbeat", "[integration][session_hooks]")
{
    established_acceptor f;
    REQUIRE(f.subject->status().is_complete());
    std::vector<plexus::node_id> stamps;
    plexus::testing::inspect(*f.subject).hooks().on_stamp_seen([&stamps](const plexus::node_id &id) { stamps.push_back(id); });
    f.hear(frame_for(wire::msg_type::heartbeat));
    REQUIRE(stamps.size() == 1);
    CHECK(stamps.front() == f.ctx.peer_id);
}
