#ifndef HPP_GUARD_TESTS_ORACLE_TRANSCRIPT_CORPUS_LIFECYCLE_H
#define HPP_GUARD_TESTS_ORACLE_TRANSCRIPT_CORPUS_LIFECYCLE_H

#include "oracle_policy.h"
#include "oracle_station.h"
#include "transcript_corpus.h"
#include "transcript_writer.h"

#include "plexus/publisher.h"
#include "plexus/topic_qos.h"
#include "plexus/subscriber.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/subscriber_qos.h"

#include "plexus/discovery/static_discovery.h"

#include <string>
#include <cstdint>

namespace oracle {

// The late joiner browses its own empty table, so it reaches b only through its explicit dial.
inline void join_late(pair_net &n, transcript_writer &out)
{
    plexus::discovery::static_discovery own_disc({});
    station<oracle_node> late{n.env, own_disc, out, "c", 0x0C, false};
    late.node().listen(plexus::io::endpoint{"inproc", "host-c:7000"});
    late.node().dial(n.ep_b);
    settle(n.env, out, "late join establish");
    {
        plexus::io::subscriber_qos qos;
        qos.durability_mode = plexus::io::durability::latest;
        plexus::subscriber<> sub{late.node(), "oracle/state", qos, app_sink{out, "c"}};
        settle(n.env, out, "late join subscribe");
    }
    late.node().close();
    settle(n.env, out, "late joiner close");
}

inline void run_late_join(pair_net &n, transcript_writer &out)
{
    plexus::publisher<> latched{n.b->node(), "oracle/state", plexus::topic_qos{.latch = true}};
    settle(n.env, out, "advertise latched");
    const std::string value = "retained-value";
    latched.publish(as_bytes(value));
    settle(n.env, out, "retain");
    join_late(n, out);
}

// b closes and is destroyed, then a fresh b under the same id listens on the same endpoint; a's redial backoff,
// drawn from its fixed seed, reconnects it on the virtual clock.
inline void run_close_reconnect(pair_net &n, transcript_writer &out)
{
    n.b->node().close();
    settle(n.env, out, "close");
    n.b.reset();
    settle(n.env, out, "destroyed");

    n.b.emplace(n.env, n.disc, out, "b", 0x0B, false);
    n.b->node().listen(n.ep_b);
    settle(n.env, out, "reconnect", 40);
}

}

#endif
