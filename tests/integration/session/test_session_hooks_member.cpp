#include "test_session_gate_common.h"

#include "plexus/io/peer_kind.h"
#include "plexus/io/message_info.h"
#include "plexus/io/object_carrier.h"
#include "plexus/io/attach_negotiator.h"

#include "plexus/io/detail/session_hooks.h"
#include "plexus/io/detail/control_sender.h"
#include "plexus/io/detail/session_intake.h"
#include "plexus/io/detail/attach_material.h"
#include "plexus/io/detail/engine_internal.h"

#include "plexus/io/security/attach_facts.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/handshake.h"
#include "plexus/wire/subscribe.h"

#include "plexus/node_id.h"

#include "plexus/testing/inspect.h"

#include <catch2/catch_test_macros.hpp>

#include <vector>
#include <string_view>
#include <type_traits>

using namespace session_gate_fixture;

namespace {

using hooks_type      = plexus::io::detail::session_hooks;
using key_access      = plexus::testing::inspection_access;
using sender_type     = plexus::io::detail::control_sender<inproc_policy>;
using intake_type     = plexus::io::detail::session_intake<inproc_policy>;
using material_type   = plexus::io::detail::attach_material;
using negotiator_type = plexus::io::attach_negotiator<inproc_policy>;

using plexus::io::security::attach_role;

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

template<typename T>
concept sends_without_key = requires(T &t) { t.send(wire::msg_type::heartbeat); };

template<typename T>
concept sends_with_key = requires(T &t, plexus::io::detail::engine_internal_t key) { t.send(key, wire::msg_type::heartbeat); };

template<typename T>
concept primes_without_key = requires(T &t) { t.prime(); };

template<typename T>
concept primes_with_key = requires(T &t, plexus::io::detail::engine_internal_t key) { t.prime(key); };

template<typename T>
concept assembles_without_key = requires(T &t, const wire::handshake_request &req, const plexus::node_id &id) { t.assemble(req, attach_role::responder, id, id, true); };

template<typename T>
concept assembles_with_key = requires(T &t, plexus::io::detail::engine_internal_t key, const wire::handshake_request &req, const plexus::node_id &id) {
    t.assemble(key, req, attach_role::responder, id, id, true);
};

template<typename T>
concept latches_peer_proof_without_key = requires(T &t, const wire::handshake_response &resp) { t.latch_peer_proof(resp); };

template<typename T>
concept latches_peer_proof_with_key = requires(T &t, plexus::io::detail::engine_internal_t key, const wire::handshake_response &resp) { t.latch_peer_proof(key, resp); };

template<typename T>
concept installs_on_accept_without_key = requires(T &t) { t.install_on_accept(true); };

template<typename T>
concept installs_on_accept_with_key = requires(T &t, plexus::io::detail::engine_internal_t key) { t.install_on_accept(key, true); };

template<typename T>
concept clears_identity_without_key = requires(T &t) { t.clear_identity(); };

template<typename T>
concept clears_identity_with_key = requires(T &t, plexus::io::detail::engine_internal_t key) { t.clear_identity(key); };

template<typename T>
concept proves_response_without_key = requires(T &t) { t.response_proof(); };

template<typename T>
concept proves_response_with_key = requires(T &t, plexus::io::detail::engine_internal_t key) { t.response_proof(key); };

template<typename T>
concept proves_facts_without_key = requires(T &t, const plexus::io::security::attach_facts &facts) { t.response_proof(facts); };

template<typename T>
concept proves_facts_with_key = requires(T &t, plexus::io::detail::engine_internal_t key, const plexus::io::security::attach_facts &facts) { t.response_proof(key, facts); };

template<typename T>
concept starts_without_key = requires(T &t) { t.start(); };

template<typename T>
concept sends_with_minted_key = requires(T &t) { t.send({}, wire::msg_type::heartbeat); };

template<typename T>
concept primes_with_minted_key = requires(T &t) { t.prime({}); };

static_assert(!std::is_base_of_v<hooks_type, session>);

static_assert(surfaces_subscribe_outcome<hooks_type> && delivers_to_sink<hooks_type> && fires_object_route<hooks_type>);
static_assert(fires_stamp_seen<hooks_type> && fires_decline_seen<hooks_type> && asks_admit_refused<hooks_type>);
static_assert(!fires_any_hook<session>);

static_assert(!hooks_without_key<session>);
static_assert(hooks_with_inspection_key<session>);

static_assert(!sends_without_key<sender_type> && sends_with_key<sender_type>);
static_assert(!primes_without_key<negotiator_type> && primes_with_key<negotiator_type>);
static_assert(!assembles_without_key<negotiator_type> && assembles_with_key<negotiator_type>);
static_assert(!latches_peer_proof_without_key<negotiator_type> && latches_peer_proof_with_key<negotiator_type>);
static_assert(!installs_on_accept_without_key<negotiator_type> && installs_on_accept_with_key<negotiator_type>);
static_assert(!clears_identity_without_key<negotiator_type> && clears_identity_with_key<negotiator_type>);
static_assert(!proves_response_without_key<negotiator_type> && proves_response_with_key<negotiator_type>);
static_assert(!proves_facts_without_key<material_type> && proves_facts_with_key<material_type>);
static_assert(starts_without_key<intake_type>);

static_assert(!std::is_default_constructible_v<plexus::io::detail::engine_internal_t>);
static_assert(!sends_with_minted_key<sender_type> && !primes_with_minted_key<negotiator_type>);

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
