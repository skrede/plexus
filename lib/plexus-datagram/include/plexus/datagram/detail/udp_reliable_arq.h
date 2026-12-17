#ifndef HPP_GUARD_PLEXUS_DATAGRAM_DETAIL_UDP_RELIABLE_ARQ_H
#define HPP_GUARD_PLEXUS_DATAGRAM_DETAIL_UDP_RELIABLE_ARQ_H

#include "plexus/datagram/detail/seq_ring.h"
#include "plexus/datagram/detail/udp_rto_estimator.h"
#include "plexus/datagram/detail/udp_reorder_buffer.h"

#include "plexus/policy.h"

#include "plexus/io/detail/pending_ops.h"

#include "plexus/detail/compat.h"

#include "plexus/wire/udp_ack.h"

#include <span>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>
#include <system_error>

namespace plexus::datagram::detail {

// A selective-repeat sliding-window sender + a head-of-line reorder receiver + an adaptive RFC 6298 RTO (Karn's
// algorithm): every reliable datagram is delivered in publish order, retransmitting only the lost segment.
struct udp_arq_options
{
    // The selective-ack bitmap names only bitmap_bits holes above the cumulative edge; holes beyond a larger window
    // fall back to per-segment RTO-driven retransmit (idempotent at the receiver).
    std::size_t window{512};                    // in-flight segment bound (< 2^15)
    std::chrono::milliseconds initial_rto{200}; // before any RTT sample
    std::chrono::milliseconds min_rto{50};
    std::chrono::milliseconds max_rto{2000};
    std::uint8_t max_retransmit{6}; // cap -> connection-fatal on exhaustion
};

static_assert(udp_arq_options{}.window <= wire::udp_ack::bitmap_bits * 2,
              "default ARQ window outruns the selective-ack bitmap by more than the "
              "RTO-fallback design budget — widen wire::udp_ack::bitmap_bits with it");

template<typename Executor, typename Timer>
    requires plexus::timer<Timer> && std::constructible_from<Timer, Executor>
class udp_reliable_arq
{
public:
    using timer_type = Timer;
    using clock      = std::chrono::steady_clock;
    using ms         = std::chrono::milliseconds;

    enum class submit_result : std::uint8_t
    {
        admitted,
        window_full
    };

    // CONTRACT: both ends start at the same initial_seq, so the cumulative-ack edge holds from the first segment.
    explicit udp_reliable_arq(Executor executor, udp_arq_options cfg = {}, std::uint16_t initial_seq = 0)
            : m_executor(executor)
            , m_cfg(cfg)
            , m_slots(cfg.window == 0 ? std::size_t{512} : std::min(cfg.window, std::size_t{udp_reorder_buffer::half_space} - 1), initial_seq)
            , m_recv(m_slots.window(), initial_seq)
            , m_next(initial_seq)
            , m_rto(cfg.initial_rto, cfg.min_rto, cfg.max_rto)
            , m_pending()
    {
        for(auto &s : m_slots)
            s.timer = std::make_unique<timer_type>(m_executor);
        m_recv.on_deliver(
                [this](std::uint16_t seq, bool fragmented, std::span<const std::byte> bytes)
                {
                    if(m_on_deliver_seq_cb)
                        m_on_deliver_seq_cb(seq, fragmented, bytes);
                });
    }

    udp_reliable_arq(const udp_reliable_arq &)            = delete;
    udp_reliable_arq &operator=(const udp_reliable_arq &) = delete;

    void on_transmit(plexus::detail::move_only_function<void(std::uint16_t, std::span<const std::byte>, bool)> cb)
    {
        m_on_transmit_cb = std::move(cb);
    }

    void on_send_ack(plexus::detail::move_only_function<void(const wire::udp_ack &)> cb)
    {
        m_on_send_ack_cb = std::move(cb);
    }

    void on_deliver_seq(plexus::detail::move_only_function<void(std::uint16_t, bool, std::span<const std::byte>)> cb)
    {
        m_on_deliver_seq_cb = std::move(cb);
    }

    void on_exhausted(plexus::detail::move_only_function<void()> cb)
    {
        m_on_exhausted_cb = std::move(cb);
    }

    void on_window_advance(plexus::detail::move_only_function<void()> cb)
    {
        m_on_window_advance_cb = std::move(cb);
    }

    bool window_has_room() const noexcept
    {
        return in_flight() < m_slots.window();
    }

    submit_result submit(std::span<const std::byte> payload, bool fragmented = false)
    {
        if(in_flight() >= m_slots.window())
            return submit_result::window_full;
        const std::uint16_t seq = m_next++;
        auto &slot              = m_slots.at(seq);
        slot.bytes.assign(payload.begin(), payload.end());
        slot.outstanding   = true;
        slot.retransmitted = false;
        slot.retransmits   = 0;
        slot.fragmented    = fragmented;
        slot.sent_at       = clock::now();
        transmit(seq, slot);
        arm(seq);
        return submit_result::admitted;
    }

    void on_segment(std::uint16_t seq, bool fragmented, std::span<const std::byte> payload)
    {
        m_recv.feed(seq, fragmented, payload);
        send_ack();
    }

    void on_ack(const wire::udp_ack &ack)
    {
        slide_to(static_cast<std::uint16_t>(ack.cumulative + 1));
        for(std::size_t i = 0; i < wire::udp_ack::bitmap_bits; ++i)
        {
            if(!ack.hole_received(i))
                continue;
            const auto seq = static_cast<std::uint16_t>(ack.cumulative + 2 + i);
            ack_hole(seq);
        }
    }

    void cancel()
    {
        m_dead = true;
        for(auto &s : m_slots)
            s.timer->cancel();
        m_pending.close();
    }

    plexus::io::detail::pending_ops &pending() noexcept
    {
        return m_pending;
    }

    std::size_t in_flight() const noexcept
    {
        return static_cast<std::uint16_t>(m_next - m_slots.base());
    }

    std::size_t window_room() const noexcept
    {
        return m_slots.window() - in_flight();
    }

    ms rto() const noexcept
    {
        return m_rto.rto();
    }

private:
    struct slot
    {
        std::vector<std::byte> bytes;
        std::unique_ptr<timer_type> timer;
        clock::time_point sent_at;
        std::uint8_t retransmits{0};
        bool outstanding{false};
        bool retransmitted{false};
        bool fragmented{false};
    };

    Executor m_executor;
    udp_arq_options m_cfg;
    seq_ring<slot> m_slots;
    udp_reorder_buffer m_recv;
    std::uint16_t m_next;
    udp_rto_estimator m_rto;
    plexus::io::detail::pending_ops m_pending;
    bool m_dead{false};
    plexus::detail::move_only_function<void(std::uint16_t, std::span<const std::byte>, bool)> m_on_transmit_cb;
    plexus::detail::move_only_function<void(const wire::udp_ack &)> m_on_send_ack_cb;
    plexus::detail::move_only_function<void(std::uint16_t, bool, std::span<const std::byte>)> m_on_deliver_seq_cb;
    plexus::detail::move_only_function<void()> m_on_exhausted_cb;
    plexus::detail::move_only_function<void()> m_on_window_advance_cb;

    void transmit(std::uint16_t seq, slot &s)
    {
        if(m_on_transmit_cb)
            m_on_transmit_cb(seq, std::span<const std::byte>{s.bytes}, s.fragmented);
    }

    void arm(std::uint16_t seq)
    {
        auto &s = m_slots.at(seq);
        s.timer->expires_after(m_rto.backed_off(s.retransmits)); // Karn backoff per retransmit
        m_pending.begin();
        s.timer->async_wait(
                [this, seq](std::error_code ec)
                {
                    m_pending.end();
                    if(ec || m_dead)
                        return;
                    on_rto(seq);
                });
    }

    void on_rto(std::uint16_t seq)
    {
        if(!m_slots.holds(seq) || !m_slots.at(seq).outstanding)
            return; // already acked between fire and dispatch
        auto &s = m_slots.at(seq);
        if(s.retransmits >= m_cfg.max_retransmit)
            return exhausted();
        ++s.retransmits;
        s.retransmitted = true; // Karn: this segment yields no RTT sample
        transmit(seq, s);
        arm(seq);
    }

    void slide_to(std::uint16_t new_base)
    {
        const std::uint16_t before = m_slots.base();
        // Never slide the base past next-to-send: an ack ahead of the highest-sent seq would
        // otherwise underflow in_flight() and wedge the window at window_full.
        for(auto ahead = static_cast<std::uint16_t>(new_base - before); ahead != 0 && ahead < udp_reorder_buffer::half_space && m_slots.base() != m_next; --ahead)
        {
            free_segment(m_slots.base(), /*sample_rtt=*/true);
            m_slots.advance();
        }
        if(m_slots.base() != before && m_on_window_advance_cb)
            m_on_window_advance_cb();
    }

    // A selectively-acked hole above the base: cancel its retransmit; the gap below it keeps the base.
    void ack_hole(std::uint16_t seq)
    {
        if(!m_slots.holds(seq))
            return; // below base (already freed) or out of window
        free_segment(seq, /*sample_rtt=*/true);
    }

    void free_segment(std::uint16_t seq, bool sample_rtt)
    {
        auto &s = m_slots.at(seq);
        if(!s.outstanding)
            return;
        s.timer->cancel();
        if(sample_rtt && !s.retransmitted) // Karn: only an unambiguous (un-retransmitted) sample
            m_rto.sample(std::chrono::duration_cast<ms>(clock::now() - s.sent_at));
        s.outstanding = false;
    }

    void send_ack()
    {
        if(!m_on_send_ack_cb)
            return;
        wire::udp_ack ack;
        ack.cumulative = m_recv.cumulative();
        // Bitmap offset i names seq (cumulative + 2 + i), i.e. reorder offset (i + 1); the
        // sender decode (on_ack) uses the identical mapping.
        for(std::size_t i = 0; i < wire::udp_ack::bitmap_bits; ++i)
            if(m_recv.buffered_at(i + 1))
                ack.mark_hole(i);
        m_on_send_ack_cb(ack);
    }

    void exhausted()
    {
        if(m_dead)
            return;
        m_dead = true;
        if(m_on_exhausted_cb)
            m_on_exhausted_cb();
    }
};

}

#endif
