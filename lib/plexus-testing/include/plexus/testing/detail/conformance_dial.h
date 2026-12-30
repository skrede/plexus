#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_DIAL_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_DIAL_H

#include "plexus/testing/detail/conformance_rig.h"
#include "plexus/testing/detail/conformance_probe.h"
#include "plexus/testing/detail/conformance_rules.h"
#include "plexus/testing/detail/conformance_token_rules.h"

#include "plexus/testing/conformance_adapter.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/bound_endpoint.h"

#include <cstddef>
#include <optional>

namespace plexus::testing::detail {

template<conformance_adapter A>
std::optional<io::endpoint> listen_served(scenario_rig<A> &rig)
{
    const io::listen_result bound = rig.listen(rig.adapter().served_endpoint());
    rig.check(check_listen_succeeded(bound));
    if(!bound)
        return std::nullopt;
    return bound->local;
}

template<conformance_adapter A>
std::optional<io::endpoint> connect_served(scenario_rig<A> &rig)
{
    std::optional<io::endpoint> ep = listen_served(rig);
    if(ep)
        rig.connect(*ep);
    return ep;
}

template<conformance_adapter A>
void scenario_refused_dial(scenario_rig<A> &rig)
{
    const io::endpoint ep = rig.adapter().refused_endpoint();
    rig.dial(ep);
    rig.await_settled(ep);
    rig.check(gather(check_dial_settled_once(rig.log(), ep), check_dial_failed(rig.log(), ep, std::nullopt)));
}

template<conformance_adapter A>
void scenario_served_dial(scenario_rig<A> &rig)
{
    const std::optional<io::endpoint> ep = connect_served(rig);
    if(!ep)
        return;
    rig.check(gather(check_dial_settled_once(rig.log(), *ep), check_dial_connected(rig.log(), *ep)));
    if(A::config.delivers_accepts)
        rig.check(check_accepted_once(rig.log()));
}

// The cancel may run before or after its dial's result is queued, so either result is right for that dial, but only one.
// The sibling to the same endpoint connects either way.
template<conformance_adapter A>
void scenario_dial_canceled_at_once(scenario_rig<A> &rig)
{
    const std::optional<io::endpoint> ep = listen_served(rig);
    if(!ep)
        return;
    const named_dial canceled = rig.dial(*ep);
    const named_dial sibling  = rig.dial(*ep);
    rig.cancel_dial(canceled);
    rig.await([&rig, &ep] { return settlements(rig.log(), *ep) > 1; });
    rig.check(gather(check_one_dial_canceled(rig.log(), sibling), check_dials_settled_apart(rig.log(), canceled, sibling), check_sibling_connected(rig.log(), sibling)));
}

template<conformance_adapter A>
void scenario_cancel_after_settlement(scenario_rig<A> &rig)
{
    const std::optional<io::endpoint> ep = listen_served(rig);
    if(!ep)
        return;
    const named_dial settled = rig.connect(*ep);
    const std::size_t mark   = rig.log().events().size();
    rig.cancel_dial(settled);
    rig.drain();
    rig.check(check_silent_after(rig.log(), mark));
}

template<conformance_adapter A>
void scenario_cancel_never_dialed(scenario_rig<A> &rig)
{
    rig.cancel_dial(named_dial{rig.adapter().refused_endpoint(), io::dial_token{1, 1}});
    rig.drain();
    rig.check(check_silent_after(rig.log(), 0));
}

template<conformance_adapter A>
void scenario_pending_dial_canceled(scenario_rig<A> &rig)
{
    const io::endpoint ep     = rig.adapter().pending_endpoint();
    const named_dial canceled = rig.dial(ep);
    const named_dial sibling  = rig.dial(ep);
    rig.drain();
    rig.cancel_dial(canceled);
    rig.await_settled(ep);
    rig.check(gather(check_canceled_dial(rig.log(), ep, sibling.token), check_one_dial_canceled(rig.log(), sibling)));
    rig.close_transport(dialer_source);
    rig.check(gather(check_dial_failed(rig.log(), ep, io::io_error::operation_aborted), check_dials_settled_apart(rig.log(), canceled, sibling)));
}

template<conformance_adapter A>
void scenario_close_with_pending_dial(scenario_rig<A> &rig)
{
    const io::endpoint ep = rig.adapter().pending_endpoint();
    rig.dial(ep);
    rig.drain();
    rig.close_transport(dialer_source);
    rig.check(gather(check_dial_settled_once(rig.log(), ep), check_dial_failed(rig.log(), ep, io::io_error::operation_aborted), check_transport_closed_last(rig.log(), dialer_source)));
}

}

#endif
