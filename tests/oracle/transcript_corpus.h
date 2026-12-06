#ifndef HPP_GUARD_TESTS_ORACLE_TRANSCRIPT_CORPUS_H
#define HPP_GUARD_TESTS_ORACLE_TRANSCRIPT_CORPUS_H

#include "oracle_policy.h"
#include "oracle_station.h"
#include "transcript_writer.h"

#include "plexus/caller.h"
#include "plexus/expected.h"
#include "plexus/procedure.h"
#include "plexus/publisher.h"
#include "plexus/topic_qos.h"
#include "plexus/subscriber.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/message_info.h"

#include "plexus/wire/rpc_status.h"

#include "plexus/discovery/static_discovery.h"

#include <span>
#include <chrono>
#include <string>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <functional>
#include <string_view>
#include <system_error>

namespace oracle {

// a dials eagerly and b accepts, so the pair shares one session.
struct pair_net
{
    explicit pair_net(transcript_writer &out)
            : env()
            , disc({})
            , ep_a{"inproc", "host-a:5000"}
            , ep_b{"inproc", "host-b:6000"}
            , a(env, disc, out, "a", 0x0A, true)
            , b()
    {
        b.emplace(env, disc, out, "b", 0x0B, false);
    }

    oracle_env env;
    plexus::discovery::static_discovery disc;
    plexus::io::endpoint ep_a;
    plexus::io::endpoint ep_b;
    station<oracle_node> a;
    std::optional<station<oracle_node>> b;
};

class app_sink
{
public:
    app_sink(transcript_writer &out, std::string_view label)
            : m_label(label)
            , m_out(out)
    {
    }

    void operator()(std::span<const std::byte> bytes, const plexus::io::message_info &info) const
    {
        const std::string source = info.source_identity ? m_out.get().id(info.source_identity->node_id()) : std::string{"-"};
        m_out.get().line(m_label, " app seq=", info.publication_sequence, " src=", source, " ", hex(bytes));
    }

private:
    std::string m_label;
    std::reference_wrapper<transcript_writer> m_out;
};

class reply_sink
{
public:
    reply_sink(transcript_writer &out, std::string_view label)
            : m_label(label)
            , m_out(out)
    {
    }

    void operator()(const plexus::expected<plexus::reply, std::error_code> &result) const
    {
        if(result)
            m_out.get().line(m_label, " app reply ", hex(result->bytes));
        else
            m_out.get().line(m_label, " app reply error=", result.error().value());
    }

private:
    std::string m_label;
    std::reference_wrapper<transcript_writer> m_out;
};

struct echo_handler
{
    void operator()(std::span<const std::byte> param, plexus::procedure<>::reply_fn &reply) const
    {
        reply(plexus::wire::rpc_status::success, param);
    }
};

inline void run_establish(pair_net &n, transcript_writer &out)
{
    n.a.node().listen(n.ep_a);
    n.b->node().listen(n.ep_b);
    settle(n.env, out, "establish");
    n.a.node().dial(n.ep_b);
    settle(n.env, out, "duplicate dial");
}

inline void run_pubsub(pair_net &n, transcript_writer &out)
{
    std::optional<plexus::subscriber<>> sub;
    sub.emplace(n.a.node(), "oracle/telemetry", app_sink{out, "a"});
    plexus::publisher<> pub{n.b->node(), "oracle/telemetry", plexus::topic_qos{}, true};
    settle(n.env, out, "subscribe");

    for(std::int32_t i = 0; i < 3; ++i)
    {
        const std::string sample = "sample-" + std::to_string(i);
        pub.publish(as_bytes(sample));
        settle(n.env, out, "publish");
    }
    sub.reset();
    settle(n.env, out, "unsubscribe");
}

// The silent procedure never answers, so its call resolves only when the caller's deadline fires.
inline void run_request_response(pair_net &n, transcript_writer &out)
{
    plexus::procedure<> echo{n.b->node(), "oracle/echo", echo_handler{}};
    plexus::procedure<> silent{n.b->node(), "oracle/silent", [](std::span<const std::byte>, plexus::procedure<>::reply_fn &) {}};
    plexus::caller<> echo_caller{n.a.node(), "oracle/echo"};
    plexus::caller<> silent_caller{n.a.node(), "oracle/silent"};
    settle(n.env, out, "serve");

    const std::string request = "request";
    echo_caller.call(as_bytes(request), reply_sink{out, "a"});
    settle(n.env, out, "call");
    silent_caller.call(as_bytes(request), plexus::call_options{.deadline = std::chrono::milliseconds(60)}, reply_sink{out, "a"});
    settle(n.env, out, "dropped reply");
}

}

#endif
