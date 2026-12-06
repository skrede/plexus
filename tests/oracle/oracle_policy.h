#ifndef HPP_GUARD_TESTS_ORACLE_ORACLE_POLICY_H
#define HPP_GUARD_TESTS_ORACLE_ORACLE_POLICY_H

#include "plexus/node.h"
#include "plexus/policy.h"
#include "plexus/executor_verbs.h"
#include "plexus/target_profile.h"

#include "plexus/io/wire_capturing_transport.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_timer.h"
#include "plexus/inproc/inproc_channel.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/testing/test_clock.h"

#include <memory>

namespace oracle {

using plexus::testing::test_clock;

struct oracle_policy : plexus::executor_verbs<plexus::inproc::inproc_executor<test_clock>>
{
    using byte_channel_type = plexus::inproc::inproc_channel<test_clock>;
    using timer_type        = plexus::inproc::inproc_timer<test_clock>;
    using byte_owner        = std::shared_ptr<const void>;
};

static_assert(plexus::Policy<oracle_policy>);

using inner_transport   = plexus::inproc::inproc_transport<test_clock>;
using capture_policy    = plexus::io::wire_capturing_policy<oracle_policy>;
using capture_transport = plexus::io::wire_capturing_transport<inner_transport, oracle_policy>;

using oracle_node = plexus::node<capture_policy, capture_transport>;
using relay_node  = plexus::node<plexus::relay<capture_policy>, capture_transport>;

struct oracle_env
{
    oracle_env()
            : bus()
            , ex(bus)
    {
    }

    plexus::inproc::inproc_bus<test_clock> bus;
    plexus::inproc::inproc_executor<test_clock> ex;
};

}

#endif
