// The MCU-floor -fno-exceptions audit translation unit.
//
// This TU pulls the core + wire surface an MCU build needs — the routing engine, the
// peer table, the security fail-closed ctors, the wire framing/codec — and compiles it
// under -fno-exceptions -fno-rtti in the build-fnx tree. A real compile is the only
// reliable enumerator of implicit throws (bad_alloc / bad_variant_access /
// bad_optional_access); grep cannot find them. The TU links plexus::core + plexus::inproc
// only — never a facade or a backend — so the include path is exactly the MCU floor.
//
// The exception-free floor is structural here: this TU deliberately does NOT include the api facade or the
// host-side observability headers (the recording-handle header and the value-projection
// sink header). Those stay out of the MCU include graph by not being pulled, proven by the
// absence of those includes (a build that needed them would fail header-not-found). Do not
// add them.

#include "plexus/io/known_peers.h"
#include "plexus/io/handshake_fsm.h"
#include "plexus/io/routing_engine.h"
#include "plexus/io/peer_liveliness.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/fixed_peer_storage.h"
#include "plexus/io/liveliness_monitor.h"

#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/cookie_secret.h"

#include "plexus/stream/crc_serial.h"

#include "plexus/wire/topic_hash.h"
#include "plexus/wire/frame_codec.h"
#include "plexus/wire/frame_reassembler.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/fail_closed.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/node_id.h"

#include <span>
#include <chrono>
#include <cstddef>
#include <optional>

namespace {

using policy    = plexus::inproc::inproc_policy;
using transport = plexus::inproc::inproc_transport<>;
using executor  = plexus::inproc::inproc_executor<>;

// Fixed-capacity storage, so the admission path, the per-identity plexus::detail::fail_closed included, compiles under
// -fno-exceptions.
void drive_bounded_peers(const plexus::node_id &self)
{
    plexus::io::basic_known_peers<plexus::io::fixed_peer_storage<8>> bounded;
    bounded.note_peer(self, plexus::io::endpoint{.scheme = "inproc", .address = "x"});
    (void)bounded.lookup(self);
    (void)bounded.contains(self);
    bounded.forget(self);
}

// Ingest stays within capacity: fail_closed aborts under -fno-exceptions, so the over-capacity refusal is proved by the
// exceptions-enabled unit tests instead.
void drive_fixed_liveliness(executor &ex, const plexus::node_id &self)
{
    plexus::io::liveliness_monitor<policy, std::chrono::steady_clock, plexus::io::fixed_liveness_storage<8, 32>> monitor{ex};
    monitor.register_endpoint(self, 0xC0DEu, 1'000'000, 2'000'000);
    monitor.stamp_data(self, 0xC0DEu);
    monitor.stamp_seen(self);
    monitor.deregister_endpoint(self);

    plexus::io::peer_liveliness<plexus::io::fixed_liveliness_peer_storage<8>> arbiter{plexus::io::liveliness_options{}};
    arbiter.note_session_up(self);
    arbiter.note_awareness(self, 0);
    arbiter.note_heartbeat(self, 1'000);
    arbiter.evaluate(2'000);
    arbiter.note_session_down(self, 3'000);
}

void drive_crc_inbound()
{
    plexus::stream::crc_serial_inbound dec;
    dec.on_match([](std::span<const std::byte>) {});
    dec.on_drop([](plexus::wire::close_cause) {});
    dec.feed(plexus::stream::k_serial_format_id);
}

}

// The proof is structural (compile and link), so the engine is only built and torn down; no flow is driven.
int main()
{
    plexus::inproc::inproc_bus<> bus;
    executor ex{bus};
    transport tr{ex, bus};

    plexus::node_id self{};
    self[0] = std::byte{0x01};
    const plexus::io::handshake_fsm_config fsm_cfg{.self_id = self, .version_major = 1, .version_minor = 0, .compatible_version_major = 1, .compatible_version_minor = 0};
    const plexus::io::reconnect_options redial{
            .min_delay = std::chrono::milliseconds{10}, .max_delay = std::chrono::milliseconds{100}, .max_attempts = std::nullopt, .max_elapsed = std::nullopt};

    plexus::log::null_logger sink;
    plexus::io::routing_engine<policy, transport> engine{tr, ex, fsm_cfg, std::chrono::seconds{1}, redial, 0x1u, sink};

    (void)engine.messages();
    (void)engine.awareness().routes().peers();

    drive_bounded_peers(self);
    drive_fixed_liveliness(ex, self);
    drive_crc_inbound();
    return 0;
}
