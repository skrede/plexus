#ifndef HPP_GUARD_PLEXUS_RECORDER_H
#define HPP_GUARD_PLEXUS_RECORDER_H

#include "plexus/node_id.h"
#include "plexus/recorder_options.h"
#include "plexus/wire_capture_qos.h"

#include "plexus/detail/compat.h"
#include "plexus/detail/affinity_check.h"
#include "plexus/detail/recorder_drain.h"
#include "plexus/detail/recorder_variant_sink.h"

#include "plexus/io/observer.h"
#include "plexus/io/capture_policy.h"

#include "plexus/io/recording/byte_sink.h"
#include "plexus/io/recording/flat_recorder.h"
#include "plexus/io/recording/recording_sink.h"
#include "plexus/io/recording/record_envelope.h"
#include "plexus/io/recording/record_stream_writer.h"
#include "plexus/io/recording/pre_buffer_controller.h"

#include "plexus/wire/varint.h"
#include "plexus/wire/frame_codec.h"

#include <span>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <variant>
#include <optional>
#include <algorithm>

namespace plexus {

// The RAII recording handle node.record returns. It owns the recording machinery
// (continuous flat_recorder or pre_buffer FDR controller over one ring) and the observer-adapter
// sink that feeds it.
//
// LIFETIME (load-bearing): the dtor DEREGISTERS the sink before any engine/executor teardown so no
// posted drain closure outlives the ring it reads; it drains the ring synchronously, then drops the
// heap drain block (an in-flight task holding a weak handle finds it expired and stops). Move-only;
// the heap block keeps the ring address stable across a move.
template<typename Engine, typename Policy>
class recorder
{
    // The recorder owns one block by shared_ptr (stable heap address across a move).
    using block = detail::recorder_block;

public:
    using anomaly_predicate = recorder_options::anomaly_predicate;

    // The engine/executor/byte_sink are borrowed and MUST outlive the recorder. The crypto
    // position records which wire-capture tap the stream used.
    recorder(Engine &engine, typename Engine::executor_type executor, const node_id &id, io::recording::byte_sink &sink, recorder_options opts, wire_crypto_position crypto)
            : m_engine(&engine)
            , m_executor(executor)
            , m_block(std::make_shared<block>(sink, opts, io::recording::flat_recorder::clock_fn{[] { return wire::now_timestamp_ns(); }}, preamble_scratch_bytes(opts.schemas)))
            , m_sink(make_sink(opts))
    {
        detail::check_affinity<Policy>(executor, "recorder");
        if(opts.mode == recording_mode::pre_buffer && opts.on_anomaly)
            m_block->pre().on_anomaly(std::move(*opts.on_anomaly));
        if(opts.mode == recording_mode::continuous)
        {
            const auto rows = schema_rows(opts.schemas);
            // The on-disk ordinals of capture_crypto_position are pinned to wire_crypto_position
            // (cleartext=0, ciphertext=1), so the cast is a forward.
            m_block->flat().open(id, m_engine->observation().capture().default_rule(), rows, static_cast<io::recording::capture_crypto_position>(crypto));
        }
        m_block->draining = true;
        m_block->rearm    = [blk = std::weak_ptr<block>(m_block), exec = held_executor(m_executor)]
        {
            if(auto live = blk.lock())
                detail::post_recorder_drain<Policy>(live, exec);
        };
        m_engine->observation().fanout().add(*m_sink);
    }

    recorder(const recorder &)            = delete;
    recorder &operator=(const recorder &) = delete;

    recorder(recorder &&other) noexcept
            : m_engine(other.m_engine)
            , m_executor(other.m_executor)
            , m_block(std::move(other.m_block))
            , m_sink(std::move(other.m_sink))
    {
        other.m_engine = nullptr;
    }

    recorder &operator=(recorder &&) = delete;

    // Deregister the sink FIRST, drain the ring out to it, then drop the drain block so an
    // already-posted task finds it expired. A dtor must not throw — the drain is wrapped.
    ~recorder()
    {
        if(m_engine == nullptr)
            return;
        detail::check_affinity<Policy>(m_executor, "~recorder");
#if defined(__cpp_exceptions)
        try
        {
            drain_to_sink();
        }
        catch(...)
        {
        }
#else
        drain_to_sink();
#endif
    }

    // pre_buffer mode: freeze the held window (alloc-free). A no-op in continuous mode.
    void trigger() noexcept
    {
        if(!detail::live_or_trip(m_engine != nullptr, "recorder::trigger"))
            return;
        detail::check_affinity<Policy>(m_executor, "recorder::trigger");
        if(auto *p = std::get_if<io::recording::pre_buffer_controller>(&m_block->machinery))
        {
            p->trigger();
            m_block->kick();
        }
    }

    std::uint64_t captured_span() const noexcept
    {
        if(!detail::live_or_trip(m_engine != nullptr, "recorder::captured_span"))
            return 0;
        detail::check_affinity<Policy>(m_executor, "recorder::captured_span");
        if(const auto *p = std::get_if<io::recording::pre_buffer_controller>(&m_block->machinery))
            return p->captured_span();
        return 0;
    }

    // Drive one bounded cooperative drain batch; returns true while work remains.
    bool pump()
    {
        if(!detail::live_or_trip(m_engine != nullptr, "recorder::pump"))
            return false;
        detail::check_affinity<Policy>(m_executor, "recorder::pump");
        return m_block->pump();
    }

    void flush()
    {
        if(!detail::live_or_trip(m_engine != nullptr, "recorder::flush"))
            return;
        detail::check_affinity<Policy>(m_executor, "recorder::flush");
        m_block->flush();
    }

    // The cached head+defs preamble the recorder wrote at open(), for a rotating sink to re-emit per
    // segment. Empty in pre_buffer mode (no once-at-open preamble).
    std::span<const std::byte> preamble() const
    {
        if(!detail::live_or_trip(m_engine != nullptr, "recorder::preamble"))
            return {};
        detail::check_affinity<Policy>(m_executor, "recorder::preamble");
        if(const auto *f = std::get_if<io::recording::flat_recorder>(&m_block->machinery))
            return f->preamble();
        return {};
    }

private:
    // The block-held rearm closure owns the executor, so a move of the recorder cannot leave it aliasing a destroyed member.
    using held_executor = detail::held_executor<typename Engine::executor_type>;

    Engine *m_engine;
    typename Engine::executor_type m_executor;
    std::shared_ptr<block> m_block;
    std::unique_ptr<io::observer> m_sink;

    // Deregister the sink FIRST, then drain the ring out to it and flush.
    void drain_to_sink()
    {
        m_engine->observation().fanout().remove(*m_sink);
        if(m_block)
            m_block->drain_to_sink();
    }

    // The sink stamps each sample with topic-hash -> fidelity and -> producer-type_id resolvers so
    // an offline projector keys it to the declared schema, and carries the per-topic record-rate
    // rules gated before the ring push.
    std::unique_ptr<io::observer> make_sink(const recorder_options &opts)
    {
        auto sink = std::make_unique<detail::recorder_variant_sink>(
                *m_block, [engine = m_engine](std::uint64_t hash) { return engine->observation().capture().rule_for(hash).fidelity; },
                [engine = m_engine](std::uint64_t hash) { return engine->messages().registry().producer_type_id(hash); });
        sink->set_record_rates(opts.record_rates);
        sink->set_clock([] { return wire::now_timestamp_ns(); });
        return sink;
    }

    // open() copies the bytes into the stream synchronously, so the views may alias opts.schemas.
    static std::vector<io::recording::type_schema_entry> schema_rows(const std::vector<type_schema> &schemas)
    {
        std::vector<io::recording::type_schema_entry> rows;
        rows.reserve(schemas.size());
        for(const type_schema &s : schemas)
            rows.push_back({s.type_id, {}, s.message_encoding, s.schema_name, s.schema_encoding, s.schema_data});
        return rows;
    }

    // Sizes the writer's bounds-check-free scratch (wire::writer is a raw memcpy) to the worst-case
    // preamble bytes so a multi-KiB schema blob cannot overrun it.
    static std::size_t preamble_scratch_bytes(const std::vector<type_schema> &schemas)
    {
        constexpr std::size_t k_default_scratch = 64u * 1024u;
        constexpr std::size_t k_header_margin   = 256u;
        auto blob                               = [](std::size_t n) { return wire::varint_size(n) + n; };
        std::size_t need                        = k_header_margin + wire::varint_size(schemas.size());
        for(const type_schema &s : schemas)
            need += wire::varint_size(s.type_id) + blob(0) + blob(s.message_encoding.size()) + blob(s.schema_name.size()) + blob(s.schema_encoding.size()) + blob(s.schema_data.size());
        return std::max(k_default_scratch, need);
    }
};

}

#endif
