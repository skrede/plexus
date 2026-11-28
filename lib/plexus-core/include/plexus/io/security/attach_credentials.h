#ifndef HPP_GUARD_PLEXUS_IO_SECURITY_ATTACH_CREDENTIALS_H
#define HPP_GUARD_PLEXUS_IO_SECURITY_ATTACH_CREDENTIALS_H

#include "plexus/io/security/session_keys.h"
#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/cookie_secret.h"

#include "plexus/io/security_seam.h"

namespace plexus::io::security {

// The node borrows the credentials for its engine's lifetime, as it borrows an attach_policy.
class attach_credentials
{
public:
    virtual ~attach_credentials() = default;

    virtual const attach_policy &verifier() const noexcept = 0;

    virtual attach_prover make_prover() const = 0;

    virtual rand_fn make_entropy() const = 0;

    virtual io::security_seam make_transcript() const = 0;

    virtual bool derive(const io::security_negotiation &negotiation, session_keys &out) const = 0;
};

}

#endif
