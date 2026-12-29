#ifndef HPP_GUARD_PLEXUS_IO_DIAL_TOKEN_H
#define HPP_GUARD_PLEXUS_IO_DIAL_TOKEN_H

#include "plexus/detail/generation_token.h"

namespace plexus::io {

// Names one dial of one owner. It says nothing about who answered. The value-initialized token names no owner, and
// every dial issued without a token shares it.
using dial_token = plexus::detail::generation_token;

}

#endif
