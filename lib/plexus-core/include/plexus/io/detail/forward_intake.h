#ifndef HPP_GUARD_PLEXUS_IO_DETAIL_FORWARD_INTAKE_H
#define HPP_GUARD_PLEXUS_IO_DETAIL_FORWARD_INTAKE_H

#include "plexus/io/detail/forward_gate.h"

#include "plexus/io/forward_options.h"

#include "plexus/wire/forwarded_frame.h"

#include "plexus/node_id.h"

#include <set>

namespace plexus::io::detail {

class forward_intake
{
public:
    forward_intake()
            : m_consume(true)
            , m_ctx()
            , m_dedup()
            , m_suppressed()
    {
    }

    forward_intake(const forward_intake &)            = delete;
    forward_intake &operator=(const forward_intake &) = delete;

    // The node-wide forwarded-frame admission verdict, run against the shared per-(origin, arrival-relay)
    // dedup state so a duplicate never double-delivers regardless of which session carried it. Pure — the
    // gate mutates the dedup window only on an admit; the caller delivers only on admit.
    forward_admission admit(const wire::forwarded_frame &ff, const node_id &local_id, const node_id &arrival_relay)
    {
        return forward_gate(ff, local_id, arrival_relay, m_ctx.hop_budget, m_ctx.dedup_depth, m_dedup);
    }

    void set_options(const forward_options &opts)
    {
        m_ctx = make_forward_ctx(opts);
    }

    // Whether this node consumes a relayed publish addressed to it. A node that never uses relayed
    // routes still admits a forwarded frame through the shared dedup gate (so a relay re-fanning it
    // stays sequenced) but never delivers it to its own subscribers — the receive-side half of the
    // never posture, the send/reply half living at the forward_rpc and call-fallback selection sites.
    // The per-origin overload additionally retires relayed delivery for a single origin because a live
    // direct session to that origin supersedes the relayed one.
    void set_consume(bool consume) noexcept
    {
        m_consume = consume;
    }

    bool consumes() const noexcept
    {
        return m_consume;
    }

    // Cold path (direct-session lifecycle only): retire / restore relayed delivery for one origin whose
    // direct session supersedes / has lost the relayed path. A suppressed origin's frame is still admitted
    // through the shared dedup window and only dropped at local delivery, so the window stays sequenced and
    // resume delivers the next frame with no gap.
    void suppress(const node_id &origin)
    {
        m_suppressed.insert(origin);
    }

    void resume(const node_id &origin)
    {
        m_suppressed.erase(origin);
    }

    forward_dedup_table &dedup() noexcept
    {
        return m_dedup;
    }

    bool consumes_from(const node_id &origin) const noexcept
    {
        return m_consume && m_suppressed.find(origin) == m_suppressed.end();
    }

private:
    bool m_consume;
    forward_ctx m_ctx;
    forward_dedup_table m_dedup;
    std::set<node_id> m_suppressed;
};

}

#endif
