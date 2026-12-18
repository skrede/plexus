#ifndef HPP_GUARD_PLEXUS_IO_BOUND_ENDPOINT_H
#define HPP_GUARD_PLEXUS_IO_BOUND_ENDPOINT_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"

#include "plexus/detail/expected.h"

#include <cstdint>

namespace plexus::io {

// port is 0 for a scheme with no port. wildcard is the backend's fact about the bind, never parsed from the request.
struct bound_endpoint
{
    io::endpoint local;
    std::uint16_t port;
    bool wildcard;
};

using listen_result = plexus::detail::expected<bound_endpoint, io_error>;

}

#endif
