#ifndef HPP_GUARD_PLEXUS_IO_WIRE_CAPTURING_TRANSPORT_H
#define HPP_GUARD_PLEXUS_IO_WIRE_CAPTURING_TRANSPORT_H

#include "plexus/io/recording_channel.h"
#include "plexus/io/decorating_transport.h"

namespace plexus::io {

template<typename Inner>
using wire_capturing_policy = decorating_policy<Inner, recording_channel>;

template<typename InnerTransport, typename Inner>
using wire_capturing_transport = decorating_transport<InnerTransport, Inner, recording_channel>;

}

#endif
