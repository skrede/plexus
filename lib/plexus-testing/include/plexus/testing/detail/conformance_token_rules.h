#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_TOKEN_RULES_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_TOKEN_RULES_H

#include "plexus/testing/detail/conformance_probe.h"
#include "plexus/testing/detail/conformance_rules.h"

#include "plexus/testing/conformance_adapter.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"

#include <string>
#include <vector>
#include <cstdint>
#include <algorithm>

namespace plexus::testing::detail {

struct named_dial
{
    io::endpoint endpoint;
    io::dial_token token;
};

inline std::string describe(io::dial_token token)
{
    return "token {" + std::to_string(token.index) + ", " + std::to_string(token.generation) + "}";
}

inline std::int32_t results_of(const event_log &log, const named_dial &dial)
{
    const auto own = [&dial](const conformance_event &e) { return is_dial_result(e) && e.endpoint == dial.endpoint && e.token == dial.token; };
    return static_cast<std::int32_t>(std::ranges::count_if(log.events(), own));
}

inline std::vector<violation> check_results_carry_tokens(const event_log &log, const std::vector<named_dial> &dials)
{
    std::vector<violation> found;
    for(const conformance_event &event : log.events())
    {
        const auto given = [&event](const named_dial &dial) { return dial.endpoint == event.endpoint && dial.token == event.token; };
        if(is_dial_result(event) && std::ranges::none_of(dials, given))
            found.push_back(
                    breach("a dial's result carries the token of that dial", describe(event.token) + " on a result for " + event.endpoint.scheme + ":" + event.endpoint.address));
    }
    return found;
}

// Read before any close, so every abort is the cancel's: no other dial failure carries that error. The count catches a
// transport that ends the sibling without reporting its token.
inline std::vector<violation> check_one_dial_canceled(const event_log &log, const named_dial &sibling)
{
    std::int32_t aborts = 0;
    bool ended          = false;
    for(const conformance_event &event : log.events())
    {
        if(!is_dial_result(event) || event.endpoint != sibling.endpoint || event.error != io::io_error::operation_aborted)
            continue;
        ++aborts;
        ended = ended || event.token == sibling.token;
    }
    if(aborts <= 1 && !ended)
        return {};
    return {breach("a cancel ends the one dial it names", "the cancel of one of two dials ended the other, with " + std::to_string(aborts) + " aborts")};
}

inline std::vector<violation> check_sibling_connected(const event_log &log, const named_dial &sibling)
{
    std::vector<violation> found;
    for(const conformance_event &event : log.events())
        if(event.kind == event_kind::dial_failed && event.endpoint == sibling.endpoint && event.token == sibling.token && event.error != io::io_error::operation_aborted)
            found.push_back(breach(rule_result, "the dial beside a canceled one failed with " + describe(*event.error)));
    return found;
}

inline std::vector<violation> check_dials_settled_apart(const event_log &log, const named_dial &first, const named_dial &second)
{
    const std::int32_t results = settlements(log, first.endpoint);
    if(results == 2 && results_of(log, first) <= 1 && results_of(log, second) <= 1)
        return {};
    return {breach("a dial settles exactly once",
                   std::to_string(results) + " results for two dials, " + std::to_string(results_of(log, first)) + " and " + std::to_string(results_of(log, second)) +
                           " with their tokens")};
}

}

#endif
