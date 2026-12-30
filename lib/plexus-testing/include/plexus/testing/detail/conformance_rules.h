#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_RULES_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_RULES_H

#include "plexus/testing/detail/conformance_probe.h"

#include "plexus/testing/conformance_adapter.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/bound_endpoint.h"

#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <iterator>
#include <optional>
#include <algorithm>
#include <string_view>

namespace plexus::testing::detail {

inline constexpr std::string_view rule_result = "a verb reports the result its case expects";

inline violation breach(std::string_view rule, std::string detail)
{
    return violation{{}, {}, std::string(rule), std::move(detail)};
}

template<typename... Parts>
std::vector<violation> gather(Parts... parts)
{
    std::vector<violation> all;
    (all.insert(all.end(), std::make_move_iterator(parts.begin()), std::make_move_iterator(parts.end())), ...);
    return all;
}

inline std::string describe(io::io_error e)
{
    return "io_error " + std::to_string(static_cast<std::int32_t>(e));
}

inline std::int32_t settlements(const event_log &log, const io::endpoint &ep)
{
    const auto settles = [&ep](const conformance_event &e) { return is_dial_result(e) && e.endpoint == ep; };
    return static_cast<std::int32_t>(std::ranges::count_if(log.events(), settles));
}

inline std::int32_t count_of(const event_log &log, std::int32_t source, event_kind kind)
{
    return static_cast<std::int32_t>(std::ranges::count_if(log.events(), [=](const conformance_event &e) { return e.source == source && e.kind == kind; }));
}

inline std::vector<violation> check_no_event_in_scope(const event_log &log)
{
    std::vector<violation> found;
    for(const conformance_event &event : log.events())
        if(!event.scope.empty())
            found.push_back(breach("no completion runs inside a verb call", "an event was recorded inside " + std::string(event.scope) + "()"));
    return found;
}

inline std::vector<violation> check_dial_settled_once(const event_log &log, const io::endpoint &ep)
{
    const std::int32_t results = settlements(log, ep);
    if(results == 1)
        return {};
    return {breach("a dial settles exactly once", std::to_string(results) + " results for " + ep.scheme + ":" + ep.address)};
}

inline std::vector<violation> check_silent_after(const event_log &log, std::size_t mark)
{
    if(log.events().size() <= mark)
        return {};
    return {breach("a cancel of no pending dial records nothing", std::to_string(log.events().size() - mark) + " events after the cancel")};
}

// A channel closed locally may raise no on_error; a channel whose peer failed it may, but only before its on_closed.
inline std::vector<violation> check_channel_order(const event_log &log, std::int32_t channel, bool closed_locally)
{
    constexpr std::string_view rule = "a channel ends in one on_closed with nothing after it";
    std::int32_t closed             = 0;
    std::vector<violation> found;
    for(const conformance_event &event : log.events())
    {
        if(event.source != channel)
            continue;
        if(closed > 0)
            found.push_back(breach(rule, "an event after on_closed"));
        else if(event.kind == event_kind::error && closed_locally)
            found.push_back(breach(rule, "on_error on a channel closed locally"));
        if(event.kind == event_kind::closed)
            ++closed;
    }
    if(closed == 0)
        found.push_back(breach(rule, "no on_closed"));
    return found;
}

inline std::vector<violation> check_transport_closed_last(const event_log &log, std::int32_t transport)
{
    constexpr std::string_view rule = "a transport's on_closed fires once, after its other events";
    const auto own                  = [transport](const conformance_event &e) { return e.source == transport; };
    const auto closed               = std::ranges::find_if(log.events(), [&own](const conformance_event &e) { return own(e) && e.kind == event_kind::closed; });
    if(closed == log.events().end())
        return {breach(rule, "no on_closed")};
    const auto after = std::ranges::count_if(std::next(closed), log.events().end(), own);
    if(after == 0)
        return {};
    return {breach(rule, std::to_string(after) + " events after on_closed")};
}

inline std::vector<violation> check_dial_connected(const event_log &log, const io::endpoint &ep)
{
    std::vector<violation> found;
    for(const conformance_event &event : log.events())
        if(event.kind == event_kind::dial_failed && event.endpoint == ep)
            found.push_back(breach(rule_result, "a dial to a served endpoint failed with " + describe(*event.error)));
    return found;
}

// An empty expected error accepts any failure.
inline std::vector<violation> check_dial_failed(const event_log &log, const io::endpoint &ep, std::optional<io::io_error> expected)
{
    std::vector<violation> found;
    for(const conformance_event &event : log.events())
    {
        if(event.endpoint != ep || (event.kind != event_kind::dialed && event.kind != event_kind::dial_failed))
            continue;
        if(event.kind == event_kind::dialed)
            found.push_back(breach(rule_result, "the dial connected"));
        else if(expected && event.error != expected)
            found.push_back(breach(rule_result, "the dial failed with " + describe(*event.error) + ", not " + describe(*expected)));
    }
    return found;
}

inline std::vector<violation> check_accepted_once(const event_log &log)
{
    const std::int32_t accepted = count_of(log, listener_source, event_kind::accepted);
    if(accepted == 1)
        return {};
    return {breach(rule_result, std::to_string(accepted) + " accepts for one dial")};
}

inline std::vector<violation> check_canceled_dial(const event_log &log, const io::endpoint &ep, io::dial_token sibling)
{
    const auto own     = [&ep, sibling](const conformance_event &e) { return is_dial_result(e) && e.endpoint == ep && e.token != sibling; };
    const auto results = std::ranges::count_if(log.events(), own);
    if(results == 1 && std::ranges::find_if(log.events(), own)->error == io::io_error::operation_aborted)
        return {};
    return {breach("a canceled pending dial reports operation_aborted", std::to_string(results) + " results, not one operation_aborted")};
}

inline std::vector<violation> check_listen_succeeded(const io::listen_result &bound)
{
    if(bound)
        return {};
    return {breach(rule_result, "the listen failed with " + describe(bound.error()))};
}

inline std::vector<violation> check_listen_failed(const io::listen_result &bound, std::optional<io::io_error> expected)
{
    if(!bound && (!expected || bound.error() == *expected))
        return {};
    return {breach(rule_result, bound ? std::string("the listen succeeded") : "the listen failed with " + describe(bound.error()))};
}

inline std::vector<violation> check_no_listen_error(const event_log &log)
{
    const std::int32_t errors = count_of(log, listener_source, event_kind::error);
    if(errors == 0)
        return {};
    return {breach("a failed listen raises no on_error", std::to_string(errors) + " on_error calls on the listener")};
}

}

#endif
