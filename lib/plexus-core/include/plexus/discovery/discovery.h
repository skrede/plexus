#ifndef HPP_GUARD_PLEXUS_DISCOVERY_DISCOVERY_H
#define HPP_GUARD_PLEXUS_DISCOVERY_DISCOVERY_H

#include "plexus/io/endpoint.h"

#include <string>
#include <vector>
#include <utility>
#include <functional>

namespace plexus::discovery {

struct service_info
{
    std::string name;
    io::endpoint endpoint;
    // ordered for deterministic round-trips; a backend maps it onto its advertisement.
    std::vector<std::pair<std::string, std::string>> metadata;
};

class discovery
{
public:
    using resolved_callback  = std::function<void(const service_info &)>;
    using withdrawn_callback = std::function<void(const service_info &)>;

    virtual ~discovery() = default;

    // False when this backend cannot advertise the card (one it cannot encode, for example). A refused
    // card leaves any earlier advertisement in place.
    virtual bool advertise(const service_info &service) = 0;

    virtual void browse(const resolved_callback &on_resolved) = 0;

    // Drops the callbacks given to browse() and on_withdrawn() before anything that can fail: their owner may be gone
    // once stop() returns or throws, and does not call it again.
    virtual void stop() = 0;

    // A backend that can observe a peer leaving (a goodbye) calls this so the node removes
    // awareness immediately; a backend with no leave signal does not override the no-op default.
    virtual void on_withdrawn(const withdrawn_callback &)
    {
    }
};

}

#endif
