#ifndef HPP_GUARD_PLEXUS_IO_RECORDING_PRE_BUFFER_CONTROLLER_H
#define HPP_GUARD_PLEXUS_IO_RECORDING_PRE_BUFFER_CONTROLLER_H

#include "plexus/io/recording/byte_ring.h"
#include "plexus/io/recording/byte_sink.h"
#include "plexus/io/recording/wire_record.h"
#include "plexus/io/recording/record_envelope.h"
#include "plexus/io/recording/record_stream_writer.h"

#include "plexus/io/message_info.h"
#include "plexus/io/capture_policy.h"
#include "plexus/io/security_event.h"
#include "plexus/io/observation_events.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/wire/cursor.h"
#include "plexus/wire/varint.h"

#include "plexus/node_id.h"

#include "plexus/detail/compat.h"

#include <span>
#include <array>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <algorithm>
#include <string_view>

namespace plexus::io::recording {

// A flight-data-recorder pre-buffer: the ring overwrites drop-oldest and is never drained until a trigger freezes
// its {tail, head} indices, then the frozen window drains on the caller's turns while the ring keeps overwriting.
// plexus::detail is spelled in full because io::detail shadows it in this scope.
class pre_buffer_controller
{
public:
    using clock_fn    = plexus::detail::move_only_function<std::uint64_t()>;
    using freeze_when = plexus::detail::move_only_function<bool(const record_envelope &)>;

    pre_buffer_controller(byte_sink &sink, std::size_t ring_bytes, clock_fn clock, std::size_t drain_batch_bytes = 64u * 1024u)
            : m_sink(sink)
            , m_ring(ring_bytes, ring_policy::drop_oldest)
            , m_clock(std::move(clock))
            , m_drain_batch(drain_batch_bytes)
            , m_newest_ts(0)
            , m_oldest_ts(0)
            , m_span(0)
            , m_frozen_tail(0)
            , m_frozen_head(0)
            , m_frozen(false)
    {
    }

    void on_anomaly(freeze_when pred)
    {
        m_pred = std::move(pred);
    }

    void record_sample(std::uint64_t topic_hash, const message_info &info, std::uint64_t type_id, bool type_id_present, capture_fidelity fidelity, std::span<const std::byte> payload)
    {
        const std::uint64_t ts = m_clock();
        admit(m_writer.sample(ts, topic_hash, info, type_id, type_id_present, fidelity, payload), ts, {record_category::sample, ts, topic_hash, io::detail::drop_cause::none, 0});
    }

    void record_drop(const io::detail::drop_event &e)
    {
        const std::uint64_t ts = m_clock();
        admit(m_writer.drop(ts, e), ts, {record_category::drop, ts, e.topic_hash, e.cause, 0});
    }

    void record_qos_change(const qos_change_event &e)
    {
        const std::uint64_t ts = m_clock();
        admit(m_writer.qos_change(ts, e), ts, {record_category::qos_change, ts, e.topic_hash, io::detail::drop_cause::none, static_cast<std::uint8_t>(e.verdict)});
    }

    void record_participant(const participant_event &e)
    {
        const std::uint64_t ts = m_clock();
        admit(m_writer.participant(ts, e), ts, {record_category::participant, ts, 0, io::detail::drop_cause::none, 0});
    }

    void record_endpoint(std::string_view fqn, const endpoint_event &e)
    {
        const std::uint64_t ts = m_clock();
        admit(m_writer.endpoint(ts, fqn, e), ts, {record_category::endpoint, ts, e.topic_hash, io::detail::drop_cause::none, 0});
    }

    void record_security(const security_event &e)
    {
        const std::uint64_t ts = m_clock();
        admit(m_writer.security(ts, e), ts, {record_category::security, ts, 0, io::detail::drop_cause::none, 0});
    }

    void record_wire(wire_direction dir, std::uint64_t seq, const node_id &peer, std::span<const std::byte> bytes)
    {
        const std::uint64_t ts = m_clock();
        admit(m_writer.wire_frame(ts, dir, seq, peer, bytes), ts, {record_category::wire_frame, ts, 0, io::detail::drop_cause::none, 0});
    }

    void trigger() noexcept
    {
        m_frozen_tail = m_ring.tail();
        m_frozen_head = m_ring.head();
        m_oldest_ts   = read_oldest_ts(m_frozen_tail, m_frozen_head);
        m_span        = m_newest_ts >= m_oldest_ts ? m_newest_ts - m_oldest_ts : 0;
        m_frozen      = true;
    }

    bool frozen() const noexcept
    {
        return m_frozen;
    }

    // Latched at the freeze, so it stays reportable after the window has drained.
    std::uint64_t captured_span() const noexcept
    {
        return m_span;
    }

    bool pump()
    {
        if(!m_frozen)
            return false;
        if(m_ring.drain_window(m_sink, m_frozen_head, m_drain_batch))
            return true;
        m_frozen = false;
        return false;
    }

    void flush()
    {
        m_sink.flush();
    }

private:
    byte_sink &m_sink;
    record_stream_writer m_writer;
    byte_ring m_ring;
    clock_fn m_clock;
    freeze_when m_pred;
    std::size_t m_drain_batch;
    std::uint64_t m_newest_ts;
    std::uint64_t m_oldest_ts;
    std::uint64_t m_span;
    std::uint64_t m_frozen_tail;
    std::uint64_t m_frozen_head;
    bool m_frozen;

    void admit(std::span<const std::byte> record, std::uint64_t ts, const record_envelope &env)
    {
        m_newest_ts = ts;
        m_ring.try_push(record);
        if(m_pred && m_pred(env))
            trigger();
    }

    // Every record is framed [varint len][u8 category][u64 capture_ts]...; the prefix is copied out because the ring may wrap.
    std::uint64_t read_oldest_ts(std::uint64_t from, std::uint64_t to) const noexcept
    {
        if(from >= to)
            return m_newest_ts;
        std::array<std::byte, 24> head{};
        const std::size_t n = std::min<std::size_t>(head.size(), static_cast<std::size_t>(to - from));
        for(std::size_t i = 0; i < n; ++i)
            head[i] = m_ring.at(from + i);
        std::size_t off = 0;
        const auto len  = wire::read_varint({head.data(), n}, off);
        if(!len || off + 1u + sizeof(std::uint64_t) > n)
            return m_newest_ts;
        wire::reader r{std::span<const std::byte>{head.data() + off + 1u, sizeof(std::uint64_t)}};
        return r.u64();
    }
};

}

#endif
