#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_OPTIONS_RESOLVE_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_OPTIONS_RESOLVE_H

#include "plexus/detail/fail_closed.h"

#include "plexus/node_id.h"
#include "plexus/node_options.h"

#include "plexus/io/reconnect_options.h"
#include "plexus/io/handshake_protocol.h"

#include "plexus/io/security/attach_policy.h"

#include "plexus/log/logger.h"

#include <chrono>
#include <cstddef>
#include <cstdint>

namespace plexus::detail {

inline const io::reconnect_options &checked_reconnect(const node_options &opts)
{
    const io::reconnect_options &cfg = opts.reconnect;
    if(cfg.min_delay <= std::chrono::milliseconds::zero() || cfg.max_delay < cfg.min_delay)
        fail_closed("node_options: reconnect min_delay must be positive and max_delay at least min_delay");
    return cfg;
}

// An unset seed is the 64-bit FNV-1a of the id's bytes.
inline std::uint64_t resolved_redial_seed(const node_id &id, const node_options &opts) noexcept
{
    if(opts.redial_seed)
        return *opts.redial_seed;
    constexpr std::uint64_t k_prime = 1099511628211ull;
    std::uint64_t hash              = 14695981039346656037ull;
    for(std::byte b : id)
        hash = (hash ^ std::to_integer<std::uint64_t>(b)) * k_prime;
    return hash;
}

inline io::handshake_fsm_config make_fsm_cfg(const node_id &id, const node_options &opts, const io::security::attach_policy *gate)
{
    return io::handshake_fsm_config{.self_id                  = id,
                                    .version_major            = opts.handshake.version_major,
                                    .version_minor            = opts.handshake.version_minor,
                                    .compatible_version_major = opts.handshake.compatible_version_major,
                                    .compatible_version_minor = opts.handshake.compatible_version_minor,
                                    .local_fingerprint        = opts.handshake.local_fingerprint,
                                    .attach_policy            = gate,
                                    .handshake_retry          = opts.handshake_retry};
}

inline log::logger &resolve_logger(const node_options &opts, log::logger &default_logger)
{
    return opts.logger != nullptr ? *opts.logger : default_logger;
}

}

#endif
