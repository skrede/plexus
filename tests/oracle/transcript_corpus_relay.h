#ifndef HPP_GUARD_TESTS_ORACLE_TRANSCRIPT_CORPUS_RELAY_H
#define HPP_GUARD_TESTS_ORACLE_TRANSCRIPT_CORPUS_RELAY_H

#include "oracle_policy.h"
#include "oracle_station.h"
#include "transcript_corpus.h"
#include "transcript_writer.h"

#include "plexus/caller.h"
#include "plexus/procedure.h"
#include "plexus/publisher.h"
#include "plexus/topic_qos.h"
#include "plexus/subscriber.h"

#include "plexus/io/endpoint.h"

#include "plexus/discovery/static_discovery.h"

#include <chrono>
#include <string>
#include <cstdint>

namespace oracle {

// Each leaf browses its own empty table, so the leaves never meet: every frame between them transits the relay,
// which dials both.
struct relay_net
{
    explicit relay_net(transcript_writer &out)
            : env()
            , disc_o({})
            , disc_k({})
            , disc_r({})
            , ep_o{"inproc", "host-o:5000"}
            , ep_k{"inproc", "host-k:6000"}
            , origin(env, disc_o, out, "o", 0x1A, false)
            , consumer(env, disc_k, out, "k", 0x1C, false)
            , relay(env, disc_r, out, "r", 0x1B, false)
    {
    }

    oracle_env env;
    plexus::discovery::static_discovery disc_o;
    plexus::discovery::static_discovery disc_k;
    plexus::discovery::static_discovery disc_r;
    plexus::io::endpoint ep_o;
    plexus::io::endpoint ep_k;
    station<oracle_node> origin;
    station<oracle_node> consumer;
    station<relay_node> relay;
};

inline void relay_establish(relay_net &n, transcript_writer &out)
{
    n.origin.node().listen(n.ep_o);
    n.consumer.node().listen(n.ep_k);
    n.relay.node().dial(n.ep_o);
    n.relay.node().dial(n.ep_k);
    settle(n.env, out, "relay establish");
}

// The relay subscribes upstream only on an origin it already knows publishes the fqn, so the origin advertises before
// the consumer's demand arrives.
inline void relay_pubsub(relay_net &n, transcript_writer &out)
{
    plexus::publisher<> pub{n.origin.node(), "oracle/relayed", plexus::topic_qos{}, true};
    settle(n.env, out, "relay advertise");
    plexus::subscriber<> sub{n.consumer.node(), "oracle/relayed", app_sink{out, "k"}};
    settle(n.env, out, "relay demand");

    for(std::int32_t i = 0; i < 3; ++i)
    {
        const std::string sample = "relayed-" + std::to_string(i);
        pub.publish(as_bytes(sample));
        settle(n.env, out, "relay forward");
    }
}

// The deadline bounds the call inside the step, so its completion lands in the transcript whichever way it resolves.
inline void relay_call(relay_net &n, transcript_writer &out)
{
    plexus::procedure<> echo{n.origin.node(), "oracle/relay_echo", echo_handler{}};
    plexus::caller<> call{n.consumer.node(), "oracle/relay_echo"};
    settle(n.env, out, "relay serve");
    const std::string request = "relayed-request";
    call.call(as_bytes(request), plexus::call_options{.deadline = std::chrono::milliseconds(200)}, reply_sink{out, "k"});
    settle(n.env, out, "relay call", 12);
}

inline void run_relay(transcript_writer &out)
{
    relay_net n{out};
    relay_establish(n, out);
    relay_pubsub(n, out);
    relay_call(n, out);
}

}

#endif
