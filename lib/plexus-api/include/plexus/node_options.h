#ifndef HPP_GUARD_PLEXUS_NODE_OPTIONS_H
#define HPP_GUARD_PLEXUS_NODE_OPTIONS_H

#include "plexus/recording_qos.h"
#include "plexus/wire_capture_qos.h"

#include "plexus/io/fragmentation.h"
#include "plexus/io/route_options.h"
#include "plexus/io/report_options.h"
#include "plexus/io/host_fingerprint.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/liveliness_options.h"
#include "plexus/io/subscribe_retry_options.h"

#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/attach_credentials.h"

#include "plexus/log/logger.h"

#include <chrono>
#include <string>
#include <cstdint>
#include <optional>

namespace plexus {

// The version pair a node advertises and the minimum it accepts. A null (zero)
// local_fingerprint is the meaningful "no same-host signal" value, never a sentinel.
struct handshake_options
{
    std::uint8_t version_major{1};
    std::uint8_t version_minor{0};
    std::uint8_t compatible_version_major{1};
    std::uint8_t compatible_version_minor{0};
    io::host_fingerprint local_fingerprint{};
};

// The hot-path substrate is borrowed by reference at construction, so this aggregate carries
// only plain values and the borrowed null-object handles (attach_policy, security, logger).
struct node_options
{
    // Empty falls back to io::node_name_of(id) for the discovery service name.
    std::string name{};

    handshake_options handshake{};

    std::chrono::nanoseconds handshake_timeout{std::chrono::seconds(5)};

    // Bounds a stream transport's whole dial; zero leaves it to the OS.
    std::chrono::nanoseconds dial_timeout{std::chrono::seconds(5)};

    // 0 is today's abort-on-timeout; a non-zero count re-sends a lost handshake request that many
    // times (each spaced one handshake_timeout window) before surrendering to the same abort. Only a
    // directly-dialed point-to-point host (no card to redial off) needs it set; it is node-WIDE.
    std::uint32_t handshake_retry{0};

    io::reconnect_options reconnect{};

    // Applied only on best-effort datagram legs; ordered and reliable legs never re-send a subscribe.
    io::subscribe_retry_options subscribe_retry{};

    // Empty derives the seed from the node id, so co-started nodes do not phase-lock their redial jitter.
    std::optional<std::uint64_t> redial_seed{};

    // false is LAZY (note_peer records awareness, dials on demand); true dials off note_peer.
    bool dial_eagerly{false};

    // An admission check run after the credentials' verifier, so it needs security. Borrowed for the engine's lifetime.
    const io::security::attach_policy *attach_policy{nullptr};

    // Borrowed for the engine's lifetime. Null is the plaintext node.
    const io::security::attach_credentials *security{nullptr};

    // The cold-path log sink, borrowed. Null resolves to the node-owned inert default logger.
    log::logger *logger{nullptr};

    // The node-level per-message size default a topic with no override negotiates against.
    std::size_t max_message_bytes{io::global_default_max_message_bytes};

    // The node-scoped liveliness policy group: awareness-aging deadline, heartbeat interval,
    // heartbeat miss limit, session teardown timeout, and the fusion policy. Consumer-tunable;
    // each default's provenance (the carried aging deadline vs the swept heartbeat values) is
    // documented at the liveliness_options definition.
    io::liveliness_options liveliness{};

    // The node's own control-plane universe stamp and the loop-safety bounds an inbound peer_report is
    // admitted under. Defaults to the concrete default universe with depth-1 admission; a node on a
    // custom universe stamps the same universe it advertises on (no session field carries the
    // receiver's own universe).
    io::report_options report{};

    // The node's route-usage posture. The default prefers a direct path and uses a relayed one only
    // when no direct path is held, so a direct-only node behaves exactly as it did before relaying.
    io::route_options routes{};

    // fidelity off selects nothing, so a node that declares no recording QoS ships zero capture.
    recording_qos capture{};

    // The decorated-vs-bare channel type is fixed by the policy the node is composed over; this
    // field declares the consumer's intent and crypto position. Disabled ships no wire capture.
    wire_capture_qos wire{};
};

}

#endif
