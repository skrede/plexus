#ifndef HPP_GUARD_PLEXUS_DETAIL_INSPECTION_KEY_H
#define HPP_GUARD_PLEXUS_DETAIL_INSPECTION_KEY_H

namespace plexus::testing {

struct inspection_access;

}

namespace plexus::detail {

// A key is minted by plexus::testing::inspection_access, which only the testing library of a test or fuzz build
// defines. The friend is a forward-declared name, so this keeps internals out of production code by convention.
class inspection_key
{
    friend struct plexus::testing::inspection_access;

    inspection_key() = default;
};

}

#endif
