#ifndef HPP_GUARD_PLEXUS_DETAIL_NODE_SECURITY_H
#define HPP_GUARD_PLEXUS_DETAIL_NODE_SECURITY_H

#include "plexus/detail/fail_closed.h"
#include "plexus/detail/node_same_host.h"

#include "plexus/node_options.h"

#include "plexus/io/sealable_channel.h"

#include "plexus/io/security/all_of_policy.h"
#include "plexus/io/security/attach_policy.h"
#include "plexus/io/security/attach_credentials.h"

#include <optional>

namespace plexus::detail {

// The attach gate a node hands its engine: the credentials' verifier, then the node's attach policy when both are set,
// so a custom policy narrows the credentials' check and never replaces it. Null is the plaintext node's accept-any.
class node_security
{
public:
    explicit node_security(const node_options &opts)
            : m_gate(nullptr)
            , m_combined()
    {
        if(opts.security == nullptr)
            return;
        m_gate = &opts.security->verifier();
        if(opts.attach_policy != nullptr)
            m_gate = &m_combined.emplace(opts.security->verifier(), *opts.attach_policy);
    }

    node_security(const node_security &)            = delete;
    node_security &operator=(const node_security &) = delete;

    const io::security::attach_policy *gate() const noexcept
    {
        return m_gate;
    }

    template<typename Engine>
    void install(Engine &engine, const node_options &opts) const
    {
        if(opts.security != nullptr)
            engine.sessions().set_security(*opts.security);
    }

private:
    const io::security::attach_policy *m_gate;
    std::optional<io::security::all_of_policy> m_combined;
};

// An else chain, so a composition that always refuses instantiates no statement after its refusal (MSVC C4702).
template<typename Channel, typename... Transports>
const node_options &checked_credentials(const node_options &opts)
{
    if constexpr(pack_has_shm_member<Transports...>)
        fail_closed("node_options: security credentials cannot secure a node with a shared-memory member");
    else if constexpr(sizeof...(Transports) > 1)
        fail_closed("node_options: security credentials cannot secure a node with more than one transport");
    else if constexpr(!io::sealable_channel<Channel> && !io::self_securing_channel<Channel>)
        fail_closed("node_options: security credentials need a channel that can seal or secure itself");
    else
    {
        if(opts.handshake_retry > 0)
            fail_closed("node_options: security credentials cannot be combined with handshake retries");
        return opts;
    }
}

// Each refusal is a node that would believe itself secured while some of its traffic ran in plaintext: a verifier no
// prover answers, a lane beside the sealed session, a channel nothing can seal, a handshake retry an engaged responder
// cannot answer, or a sealing channel left unkeyed.
template<typename Channel, typename... Transports>
const node_options &checked_security(const node_options &opts)
{
    if(opts.security != nullptr)
        return checked_credentials<Channel, Transports...>(opts);
    if(opts.attach_policy != nullptr)
        fail_closed("node_options: an attach policy needs security credentials");
    if constexpr(io::sealable_channel<Channel>)
        fail_closed("node_options: a sealing channel needs security credentials");
    else
        return opts;
}

// Checked in the node's requires-clause rather than at construction, so a requires-expression detects the refusal.
template<typename Channel, typename... Transports>
concept seals_declared_schemes = !io::sealable_channel<Channel> || (sizeof...(Transports) == 1 && (io::sealable_transport<Transports> && ...));

}

#endif
