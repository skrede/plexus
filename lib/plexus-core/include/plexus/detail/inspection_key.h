#ifndef HPP_GUARD_PLEXUS_DETAIL_INSPECTION_KEY_H
#define HPP_GUARD_PLEXUS_DETAIL_INSPECTION_KEY_H

namespace plexus::testing {

struct inspection_access;

}

namespace plexus::detail {

// Only the testing library can mint a key, so a member that takes one is reachable from tests alone.
class inspection_key
{
    friend struct plexus::testing::inspection_access;

    inspection_key() = default;
};

}

#endif
