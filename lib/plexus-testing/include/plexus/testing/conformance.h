#ifndef HPP_GUARD_PLEXUS_TESTING_CONFORMANCE_H
#define HPP_GUARD_PLEXUS_TESTING_CONFORMANCE_H

#include "plexus/testing/conformance_adapter.h"

#include "plexus/testing/detail/conformance_rig.h"
#include "plexus/testing/detail/conformance_dial.h"
#include "plexus/testing/detail/conformance_rules.h"
#include "plexus/testing/detail/conformance_listen.h"
#include "plexus/testing/detail/conformance_channel.h"

#include <string>
#include <vector>
#include <utility>
#include <string_view>

namespace plexus::testing {

namespace detail {

template<conformance_adapter A>
void report(std::vector<violation> &out, std::string_view scenario, std::vector<violation> found)
{
    for(violation &v : found)
    {
        v.adapter  = std::string(A::name);
        v.scenario = std::string(scenario);
        out.push_back(std::move(v));
    }
}

// Each scenario runs on a fresh adapter, and its rig settles every kept channel before the rules read the log.
template<conformance_adapter A, typename Scenario>
void run_scenario(std::vector<violation> &out, std::vector<std::string_view> &ran, bool applies, std::string_view name, Scenario scenario)
{
    if(!applies)
        return;
    ran.push_back(name);
    scenario_rig<A> rig;
    scenario(rig);
    std::vector<violation> found = rig.settle();
    report<A>(out, name, gather(std::move(found), check_no_event_in_scope(rig.log())));
}

}

// ran receives the name of every scenario the adapter's config admits, in the order they ran.
template<conformance_adapter A>
std::vector<violation> run_conformance(std::vector<std::string_view> &ran)
{
    constexpr conformance_config has = A::config;
    std::vector<violation> found;
    const auto run = [&found, &ran](bool applies, std::string_view name, auto scenario) { detail::run_scenario<A>(found, ran, applies, name, scenario); };
    run(true, "a dial nothing listens for", detail::scenario_refused_dial<A>);
    run(true, "a dial to a served endpoint", detail::scenario_served_dial<A>);
    run(true, "a dial canceled at once", detail::scenario_dial_canceled_at_once<A>);
    run(true, "a cancel after the dial settled", detail::scenario_cancel_after_settlement<A>);
    run(true, "a cancel of an endpoint never dialed", detail::scenario_cancel_never_dialed<A>);
    run(has.holds_pending_dial, "a pending dial canceled", detail::scenario_pending_dial_canceled<A>);
    run(has.holds_pending_dial, "a close with a dial pending", detail::scenario_close_with_pending_dial<A>);
    run(true, "a listen on a served endpoint", detail::scenario_served_listen<A>);
    run(has.reports_listen_conflict, "a second listen on a bound endpoint", detail::scenario_listen_conflict<A>);
    run(has.refuses_unserved_scheme, "a listen and dial on an unserved scheme", detail::scenario_unserved_scheme<A>);
    run(has.parses_addresses, "a listen and dial on a malformed endpoint", detail::scenario_malformed_endpoint<A>);
    run(true, "a transport closed after a connection", detail::scenario_transport_close<A>);
    run(true, "a channel closed locally", detail::scenario_local_close<A>);
    run(has.delivers_accepts, "a channel whose peer closes", detail::scenario_peer_close<A>);
    run(has.delivers_accepts, "a send to a connected peer", detail::scenario_send<A>);
    return found;
}

template<conformance_adapter A>
std::vector<violation> run_conformance()
{
    std::vector<std::string_view> ran;
    return run_conformance<A>(ran);
}

}

#endif
