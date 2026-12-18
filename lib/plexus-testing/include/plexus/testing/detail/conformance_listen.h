#ifndef HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_LISTEN_H
#define HPP_GUARD_PLEXUS_TESTING_DETAIL_CONFORMANCE_LISTEN_H

#include "plexus/testing/detail/conformance_rig.h"
#include "plexus/testing/detail/conformance_dial.h"
#include "plexus/testing/detail/conformance_probe.h"
#include "plexus/testing/detail/conformance_rules.h"

#include "plexus/testing/conformance_adapter.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include <optional>

namespace plexus::testing::detail {

template<conformance_adapter A>
void scenario_served_listen(scenario_rig<A> &rig)
{
    listen_served(rig);
    rig.drain();
}

template<conformance_adapter A>
void scenario_listen_conflict(scenario_rig<A> &rig)
{
    const std::optional<io::endpoint> ep = listen_served(rig);
    if(!ep)
        return;
    rig.check(check_listen_failed(rig.listen(*ep), std::nullopt));
    rig.drain();
    rig.check(check_no_listen_error(rig.log()));
}

// A listen the transport cannot serve fails by its return value alone; the same endpoint dialed fails through a
// posted result.
template<conformance_adapter A>
void refuse_unusable(scenario_rig<A> &rig, const io::endpoint &ep, io::io_error expected)
{
    rig.check(check_listen_failed(rig.listen(ep), expected));
    rig.dial(ep);
    rig.await_settled(ep);
    rig.check(gather(check_dial_settled_once(rig.log(), ep), check_dial_failed(rig.log(), ep, expected), check_no_listen_error(rig.log())));
}

template<conformance_adapter A>
void scenario_unserved_scheme(scenario_rig<A> &rig)
{
    refuse_unusable(rig, rig.adapter().unserved_endpoint(), io::io_error::unsupported);
}

template<conformance_adapter A>
void scenario_malformed_endpoint(scenario_rig<A> &rig)
{
    refuse_unusable(rig, rig.adapter().malformed_endpoint(), io::io_error::invalid_endpoint);
}

template<conformance_adapter A>
void scenario_transport_close(scenario_rig<A> &rig)
{
    if(!connect_served(rig))
        return;
    rig.close_transport(dialer_source);
    rig.close_transport(listener_source);
    rig.check(gather(check_transport_closed_last(rig.log(), dialer_source), check_transport_closed_last(rig.log(), listener_source)));
}

}

#endif
