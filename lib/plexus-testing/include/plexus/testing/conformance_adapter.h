#ifndef HPP_GUARD_PLEXUS_TESTING_CONFORMANCE_ADAPTER_H
#define HPP_GUARD_PLEXUS_TESTING_CONFORMANCE_ADAPTER_H

#include "plexus/io/endpoint.h"
#include "plexus/io/transport_backend.h"

#include <string>
#include <cstdint>
#include <concepts>
#include <string_view>

namespace plexus::testing {

struct conformance_config
{
    // Two dials to pending_endpoint() stay pending at once.
    bool holds_pending_dial{false};
    bool delivers_accepts{false};
    bool refuses_unserved_scheme{false};
    bool reports_listen_conflict{false};
    bool parses_addresses{false};
};

struct violation
{
    std::string adapter;
    std::string scenario;
    std::string rule;
    std::string detail;
};

// pump() runs one turn and returns whether any work ran. An adapter whose completions come from the kernel blocks
// inside its own pump() for at most a turn bound it names, so pump_budget turns cover a healthy host and the kit
// itself never reads a clock. The pending, unserved and malformed endpoints are read only under their config flag.
// Every transport must take two dials to served_endpoint() at once, so one with a connection cap is given room for both.
template<typename A>
concept conformance_adapter = std::default_initializable<A> && io::transport_verbs<typename A::transport_type, typename A::channel_type> && requires(A &a) {
    { A::name } -> std::convertible_to<std::string_view>;
    { A::config } -> std::convertible_to<conformance_config>;
    { A::pump_budget } -> std::convertible_to<std::int32_t>;
    { a.listener() } -> std::same_as<typename A::transport_type &>;
    { a.dialer() } -> std::same_as<typename A::transport_type &>;
    { a.pump() } -> std::same_as<bool>;
    { a.served_endpoint() } -> std::convertible_to<io::endpoint>;
    { a.refused_endpoint() } -> std::convertible_to<io::endpoint>;
    { a.pending_endpoint() } -> std::convertible_to<io::endpoint>;
    { a.unserved_endpoint() } -> std::convertible_to<io::endpoint>;
    { a.malformed_endpoint() } -> std::convertible_to<io::endpoint>;
};

}

#endif
