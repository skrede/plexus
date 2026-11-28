#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_SECURITY_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_SESSION_SECURITY_H

#include "plexus/io/security_seam.h"
#include "plexus/io/sealable_channel.h"
#include "plexus/io/session_build_context.h"

#include "plexus/io/security/session_keys.h"
#include "plexus/io/security/attach_credentials.h"

namespace plexus::io::detail {

// Every session built after this carries the credentials, and the install closure reaches them on each accept, so
// they must outlive the engine. A channel that cannot engage gets no closure: only a self-securing one then accepts.
template<typename Policy>
void install_session_security(session_build_context<Policy> &build, const security::attach_credentials &creds)
{
    using channel_type     = typename Policy::byte_channel_type;
    build.install_security = creds.make_transcript();
    build.credentials      = &creds;
    if constexpr(sealable_channel<channel_type>)
        build.install_security_factory = [&creds](channel_type &channel, const security_negotiation &negotiation)
        {
            security::session_keys keys;
            return creds.derive(negotiation, keys) && channel.engage(keys);
        };
}

}

#endif
