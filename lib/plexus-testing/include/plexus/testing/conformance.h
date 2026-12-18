#ifndef HPP_GUARD_PLEXUS_TESTING_CONFORMANCE_H
#define HPP_GUARD_PLEXUS_TESTING_CONFORMANCE_H

#include "plexus/testing/conformance_adapter.h"

#include "plexus/testing/detail/conformance_probe.h"

#include <memory>
#include <string>
#include <vector>
#include <cstdint>
#include <utility>
#include <string_view>

namespace plexus::testing {

namespace detail {

template<conformance_adapter A>
void report(std::vector<violation> &out, std::string_view scenario, std::string_view rule, std::string detail)
{
    out.push_back(violation{std::string(A::name), std::string(scenario), std::string(rule), std::move(detail)});
}

template<conformance_adapter A>
void check_no_event_in_scope(std::vector<violation> &out, std::string_view scenario, const event_log &log)
{
    for(const conformance_event &event : log.events())
        if(!event.scope.empty())
            report<A>(out, scenario, "no completion runs inside a verb call", "an event was recorded inside " + std::string(event.scope) + "()");
}

template<conformance_adapter A>
void scenario_refused_dial(std::vector<violation> &out)
{
    constexpr std::string_view scenario = "a dial nothing listens for";
    A adapter;
    event_log log;
    std::vector<std::unique_ptr<typename A::channel_type>> held;
    install_sinks(adapter.dialer(), log, held);
    {
        const verb_scope scope(log, "dial");
        adapter.dialer().dial(adapter.refused_endpoint());
    }
    pump_until(adapter, [&log] { return log.count(event_kind::dial_failed) + log.count(event_kind::dialed) > 0; });
    drain(adapter);
    const std::int32_t failed = log.count(event_kind::dial_failed);
    if(failed != 1 || log.count(event_kind::dialed) != 0)
        report<A>(out, scenario, "a refused dial reports exactly one failure",
                  std::to_string(failed) + " failures and " + std::to_string(log.count(event_kind::dialed)) + " connections");
    check_no_event_in_scope<A>(out, scenario, log);
}

}

template<conformance_adapter A>
std::vector<violation> run_conformance()
{
    std::vector<violation> found;
    detail::scenario_refused_dial<A>(found);
    return found;
}

}

#endif
