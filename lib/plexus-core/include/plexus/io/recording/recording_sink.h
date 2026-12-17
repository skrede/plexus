#ifndef HPP_GUARD_PLEXUS_IO_RECORDING_RECORDING_SINK_H
#define HPP_GUARD_PLEXUS_IO_RECORDING_RECORDING_SINK_H

#include "plexus/io/recording/flat_recorder.h"
#include "plexus/io/recording/record_rate_gate.h"

#include "plexus/io/observer.h"
#include "plexus/io/message_info.h"
#include "plexus/io/security_event.h"
#include "plexus/io/observation_events.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/wire/topic_hash.h"

#include "plexus/detail/compat.h"

#include <span>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <string_view>

namespace plexus::io::recording {

// The message edges forward the borrowed message_view bytes, which the recorder copies into the
// ring before the turn returns (the owner's lifetime is the callback turn only).
template<typename Recorder = flat_recorder>
class recording_sink : public io::observer
{
public:
    explicit recording_sink(Recorder &recorder) noexcept
            : m_recorder(recorder)
            , m_empty_info()
    {
    }

    bool observes_data_path() const override
    {
        return true;
    }

    // Unset falls back to payload fidelity.
    void set_fidelity_resolver(plexus::detail::move_only_function<capture_fidelity(std::uint64_t)> resolver)
    {
        m_fidelity_resolver_cb = std::move(resolver);
    }

    // Unset records no type_id (a valid opaque sample).
    void set_type_id_resolver(plexus::detail::move_only_function<std::optional<std::uint64_t>(std::uint64_t)> resolver)
    {
        m_type_id_resolver_cb = std::move(resolver);
    }

    // The per-topic record-rate rules, keyed by topic_hash. Grown once here (the cold path); the
    // sample path only reads them.
    void set_record_rates(const std::vector<std::pair<std::uint64_t, record_rate_rule>> &rules)
    {
        m_rate_gate.set_rules(rules);
    }

    // The timestamp source a max_hz rule throttles against; unset disables max_hz throttling.
    void set_clock(plexus::detail::move_only_function<std::uint64_t()> clock)
    {
        m_clock_cb = std::move(clock);
    }

    void on_message_published(std::string_view fqn, const message_view &v) override
    {
        record_message(fqn, m_empty_info, v);
    }

    void on_message_delivered(std::string_view fqn, const message_info &info, const message_view &v) override
    {
        record_message(fqn, info, v);
    }

    void on_drop(const io::detail::drop_event &e) override
    {
        m_recorder.record_drop(e);
    }

    void on_qos_change(const qos_change_event &e) override
    {
        m_recorder.record_qos_change(e);
    }

    void on_participant(const participant_event &e) override
    {
        m_recorder.record_participant(e);
    }

    void on_endpoint(std::string_view fqn, const endpoint_event &e) override
    {
        m_recorder.record_endpoint(fqn, e);
    }

    void on_security(const security_event &e) override
    {
        m_recorder.record_security(e);
    }

    void on_wire(const wire_record &rec) override
    {
        m_recorder.record_wire(rec.dir, rec.seq, rec.peer, rec.bytes);
    }

private:
    Recorder &m_recorder;
    const message_info m_empty_info;
    record_rate_gate m_rate_gate;
    plexus::detail::move_only_function<std::uint64_t()> m_clock_cb;
    plexus::detail::move_only_function<capture_fidelity(std::uint64_t)> m_fidelity_resolver_cb;
    plexus::detail::move_only_function<std::optional<std::uint64_t>(std::uint64_t)> m_type_id_resolver_cb;

    void record_message(std::string_view fqn, const message_info &info, const message_view &v)
    {
        const std::uint64_t hash = wire::fqn_topic_hash(fqn);
        if(!m_rate_gate.admit(hash, m_rate_gate.needs_clock() && m_clock_cb ? m_clock_cb() : 0u))
            return;
        const std::span<const std::byte> bytes = v;
        const capture_fidelity fidelity        = m_fidelity_resolver_cb ? m_fidelity_resolver_cb(hash) : capture_fidelity::payload;
        const std::optional<std::uint64_t> id  = m_type_id_resolver_cb ? m_type_id_resolver_cb(hash) : std::nullopt;
        m_recorder.record_sample(hash, info, id.value_or(0), id.has_value(), fidelity, bytes);
    }
};

template<typename Recorder>
recording_sink(Recorder &) -> recording_sink<Recorder>;

}

#endif
