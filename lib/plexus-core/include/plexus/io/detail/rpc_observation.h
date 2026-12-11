#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_RPC_OBSERVATION_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_RPC_OBSERVATION_H

#include "plexus/io/observation_events.h"

#include "plexus/detail/compat.h"

#include "plexus/wire/rpc_status.h"

#include <cstdint>
#include <utility>
#include <string_view>

namespace plexus::io::detail {

// The surfaced view is envelope-only (correlation_id, plus status for a reply): the param and return spans are
// transient, so no borrowed span dangles into the deferred turn.
class rpc_observation
{
public:
    using rpc_hook_fn   = plexus::detail::move_only_function<void(std::string_view, const rpc_view &)>;
    using reply_hook_fn = plexus::detail::move_only_function<void(std::string_view, const rpc_reply_view &)>;

    rpc_observation()
            : m_on_rpc_call_cb()
            , m_on_rpc_serve_cb()
            , m_on_rpc_reply_cb()
    {
    }

    rpc_observation(const rpc_observation &)            = delete;
    rpc_observation &operator=(const rpc_observation &) = delete;

    void on_rpc_call(rpc_hook_fn hook)
    {
        m_on_rpc_call_cb = std::move(hook);
    }

    void on_rpc_serve(rpc_hook_fn hook)
    {
        m_on_rpc_serve_cb = std::move(hook);
    }

    void on_rpc_reply(reply_hook_fn hook)
    {
        m_on_rpc_reply_cb = std::move(hook);
    }

    void emit_rpc_call(std::string_view fqn, std::uint64_t corr_id)
    {
        if(m_on_rpc_call_cb)
            m_on_rpc_call_cb(fqn, rpc_view{.correlation_id = corr_id});
    }

    void emit_rpc_serve(std::string_view fqn, std::uint64_t corr_id)
    {
        if(m_on_rpc_serve_cb)
            m_on_rpc_serve_cb(fqn, rpc_view{.correlation_id = corr_id});
    }

    void emit_rpc_reply(std::string_view fqn, std::uint64_t corr_id, wire::rpc_status status)
    {
        if(m_on_rpc_reply_cb)
            m_on_rpc_reply_cb(fqn, rpc_reply_view{.correlation_id = corr_id, .status = status});
    }

private:
    rpc_hook_fn m_on_rpc_call_cb;
    rpc_hook_fn m_on_rpc_serve_cb;
    reply_hook_fn m_on_rpc_reply_cb;
};

}

#endif
