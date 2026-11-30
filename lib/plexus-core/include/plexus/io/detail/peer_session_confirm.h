#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_CONFIRM_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_PEER_SESSION_CONFIRM_H

#include "plexus/io/detail/warn_line.h"
#include "plexus/io/detail/peer_session_complete.h"
#include "plexus/io/detail/peer_session_lifecycle.h"

#include "plexus/io/peer_kind.h"
#include "plexus/io/security_seam.h"

namespace plexus::io::detail {

// The dialer's heartbeat goes out first, so the responder's confirmation never waits for the heartbeat interval.
template<typename Session>
void establish_session(Session &s)
{
    if(s.m_negotiator.engaged() && session_kind(s) == peer_kind::dialed)
        s.emit_heartbeat();
    s.m_last_admitted        = Session::clock_type::now();
    s.m_forwarders_installed = true;
    fire_connect_edge(s);
    resubscribe_all(s);
    redeclare_all(s);
    s.maybe_fire_ready();
}

// The expiry is quiet: a rejected edge would name an identity the claimant may have taken from a real peer.
template<typename Session>
void await_key_confirmation(Session &s)
{
    s.m_key_unconfirmed = true;
    s.m_session_timer.arm(s.m_handshake_timeout,
                          [&s]
                          {
                              if(s.m_torn_down || !s.m_key_unconfirmed)
                                  return;
                              warn_line line;
                              line.append("plexus: unconfirmed session claiming ");
                              line.append_id(s.peer_identity());
                              line.append(" closed at the handshake timeout");
                              s.m_logger.warn(line.view());
                              quiet_tear_down(s);
                          });
}

// After the install only a frame that opened under the session keys reaches the session, so the first one confirms
// them; over TLS or DTLS it is the first frame after the channel secured itself.
template<typename Session>
void confirm_key(Session &s)
{
    if(!s.m_key_unconfirmed)
        return;
    s.m_key_unconfirmed = false;
    s.m_session_timer.cancel();
    if(s.m_admit_complete_cb && !s.m_admit_complete_cb(s.peer_identity(), session_kind(s)))
        return demote_loser(s);
    establish_session(s);
}

// A responder's request carries no proof of the key, so an accepted secured session is held unannounced, unfiled and
// out of the dedup until its keys confirm.
template<typename Session>
void admit_session(Session &s)
{
    const bool held = s.m_negotiator.engaged() && session_kind(s) == peer_kind::accepted;
    if(!held && s.m_admit_complete_cb && !s.m_admit_complete_cb(s.peer_identity(), session_kind(s)))
        return demote_loser(s);
    if(const install_result result = s.m_negotiator.install_on_accept(channel_is_self_securing(s)); result != install_result::installed)
        return result == install_result::no_hook ? refuse_posture(s) : refuse_degraded(s);
    if(held)
        return await_key_confirmation(s);
    establish_session(s);
}

}

#endif
