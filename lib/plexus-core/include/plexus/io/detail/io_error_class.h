#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_IO_ERROR_CLASS_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_IO_ERROR_CLASS_H

#include "plexus/io/io_error.h"

namespace plexus::io::detail {

// A permanent error means no redial of the same endpoint can succeed. The switch has no default arm so that a new
// io_error fails the build under -Wswitch until it is given a verdict here.
constexpr bool is_permanent(io_error e) noexcept
{
    switch(e)
    {
        case io_error::unsupported:
        case io_error::invalid_endpoint:
            return true;
        case io_error::connection_refused:
        case io_error::broken_pipe:
        case io_error::connection_reset:
        case io_error::timed_out:
        case io_error::address_in_use:
        case io_error::operation_aborted:
        case io_error::message_too_large:
        case io_error::would_block:
        case io_error::unknown:
            return false;
    }
    return false;
}

}

#endif
