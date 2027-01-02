#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PROVIDER_REGISTRY_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PROVIDER_REGISTRY_H

#include "plexus/io/detail/reply_path.h"
#include "plexus/io/detail/rpc_observation.h"

#include "plexus/io/subscription_endpoint.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include "plexus/wire/rpc_frame.h"
#include "plexus/wire/rpc_status.h"
#include "plexus/wire/topic_hash.h"

#include <span>
#include <string>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>
#include <unordered_map>

namespace plexus::io::detail {

template<typename Channel>
class provider_registry
{
    using peer          = typename subscription_endpoint<Channel>::peer;
    using reply_fn      = typename reply_path<Channel>::reply_fn;
    using reply_context = typename reply_path<Channel>::reply_context;

public:
    using handler_fn = plexus::detail::move_only_function<void(std::span<const std::byte> param, reply_fn &)>;

    provider_registry(reply_path<Channel> &reply, rpc_observation &observation, subscription_endpoint<Channel> &endpoint)
            : m_reply(reply)
            , m_observation(observation)
            , m_endpoint(endpoint)
            , m_providers()
            , m_hash_to_fqn()
    {
    }

    provider_registry(const provider_registry &)            = delete;
    provider_registry &operator=(const provider_registry &) = delete;

    void serve(std::string_view fqn, handler_fn handler)
    {
        m_hash_to_fqn[wire::fqn_topic_hash(fqn)] = std::string{fqn};
        m_providers[std::string{fqn}]            = std::move(handler);
    }

    void retire(std::string_view fqn)
    {
        m_hash_to_fqn.erase(wire::fqn_topic_hash(fqn));
        m_providers.erase(std::string{fqn});
    }

    // An unserved hash replies no_handler, unless the subscriber registry knows the fqn from a prior attach (a known
    // topic whose provider is gone), which replies fqn_not_found instead.
    bool dispatch(const peer &p, std::span<const std::byte> inner, std::uint64_t session_id, const node_id *reply_origin)
    {
        auto decoded = wire::decode_rpc_request(inner);
        if(!decoded)
            return false;

        const reply_context ctx{&p.channel, m_reply.requester_of(p.channel), decoded->header, session_id, reply_origin != nullptr, reply_origin ? *reply_origin : node_id{}};

        auto hash_it = m_hash_to_fqn.find(ctx.req_hdr.topic_hash);
        if(hash_it == m_hash_to_fqn.end())
        {
            auto status = m_endpoint.registry().fqn_for(ctx.req_hdr.topic_hash).empty() ? wire::rpc_status::no_handler : wire::rpc_status::fqn_not_found;
            m_reply.emit_reply(ctx, status, {});
            return true;
        }
        reply_fn &reply = m_reply.bind_reply(ctx);
        m_observation.emit_rpc_serve(hash_it->second, ctx.req_hdr.correlation_id);
        m_providers.find(hash_it->second)->second(decoded->param_data, reply);
        return true;
    }

private:
    reply_path<Channel> &m_reply;
    rpc_observation &m_observation;
    subscription_endpoint<Channel> &m_endpoint;
    std::unordered_map<std::string, handler_fn> m_providers;
    std::unordered_map<std::uint64_t, std::string> m_hash_to_fqn;
};

}

#endif
