#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_RELAY_POSTURE_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_RELAY_POSTURE_H

#include "plexus/node_id.h"
#include "plexus/relay_posture.h"

#include "plexus/io/route_options.h"
#include "plexus/io/null_peer_report_emitter.h"

#include "plexus/log/logger.h"

#include "plexus/graph/participant_record.h"

#include <cstddef>
#include <string_view>
#include <type_traits>

namespace plexus::detail {

template<typename Engine>
class node_relay_posture
{
public:
    node_relay_posture() noexcept
            : m_warned(false)
    {
    }

    node_relay_posture(const node_relay_posture &)            = delete;
    node_relay_posture &operator=(const node_relay_posture &) = delete;

    relay_posture check(const Engine &engine, const plexus::node_id &self, log::logger &logger) const
    {
        const relay_posture posture = compute(engine, self);
        disclose_once(posture, logger);
        return posture;
    }

private:
    static constexpr std::size_t k_relay_routes_disclosure_threshold = 1;

    mutable bool m_warned;

    static std::size_t count_routes_via_relays(const Engine &engine, const plexus::node_id &self)
    {
        std::size_t via = 0;
        engine.awareness().routes().peers().for_each_candidate(
                [&](const plexus::node_id &id, const graph::route &reach, const graph::provenance &)
                {
                    if(reach.via.has_value() && id != self)
                        ++via;
                });
        return via;
    }

    static relay_posture compute(const Engine &engine, const plexus::node_id &self)
    {
        relay_posture posture{};
        if constexpr(!std::is_same_v<typename Engine::peer_report_emitter_type, io::null_peer_report_emitter>)
        {
            posture.offering_relay   = true;
            posture.reported_origins = engine.awareness().relay().reported_count();
        }
        posture.routes_via_relays = count_routes_via_relays(engine, self);
        posture.declining         = engine.awareness().route_options().usage == io::route_usage::never;
        return posture;
    }

    static std::string_view line(const relay_posture &posture) noexcept
    {
        if(posture.offering_relay)
            return "plexus: node offers a cooperative relay path for its reported origins (self_check)";
        if(posture.declining)
            return "plexus: node cooperatively declines relayed use — a request to peers, not a security boundary (self_check)";
        return "plexus: node reaches one or more destinations via a relay (self_check)";
    }

    void disclose_once(const relay_posture &posture, log::logger &logger) const
    {
        if(m_warned)
            return;
        if(!posture.offering_relay && posture.routes_via_relays < k_relay_routes_disclosure_threshold && !posture.declining)
            return;
        logger.warn(line(posture));
        m_warned = true;
    }
};

}

#endif
