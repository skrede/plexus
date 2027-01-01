#ifndef HPP_GUARD_TESTS_INTEGRATION_ENGINE_TEST_PROTOCOL_CLOSE_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_ENGINE_TEST_PROTOCOL_CLOSE_COMMON_H

#include "integration/session/test_moved_card_common.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/observer.h"
#include "plexus/io/redial_state.h"
#include "plexus/io/lifecycle_event.h"
#include "plexus/io/reconnect_options.h"
#include "plexus/io/decorating_transport.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/log/logger.h"

#include "plexus/wire/frame.h"
#include "plexus/wire/close_cause.h"
#include "plexus/wire/frame_codec.h"
#include "plexus/wire/frame_reassembler.h"

#include "plexus/detail/compat.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <string>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <string_view>

namespace protocol_close_fixture {

using namespace moved_card_fixture;
namespace wire = plexus::wire;
using bytes_t  = std::vector<std::byte>;
using plexus::io::redial_state;
using plexus::io::lifecycle_edge;
using plexus::io::lifecycle_event;
using plexus::io::detail::drop_cause;

// Parses what arrives and hands every frame of one read up in the same turn. A framing error closes the channel first and
// is reported last, as the lwIP channel does it.
template<typename Inner>
class parsing_channel
{
public:
    explicit parsing_channel(std::unique_ptr<Inner> inner)
            : m_inner(std::move(inner))
            , m_reassembler()
            , m_on_protocol_close_cb()
            , m_on_data_cb()
    {
        m_inner->on_data([this](std::span<const std::byte> read) { parse(read); });
    }

    parsing_channel(const parsing_channel &)            = delete;
    parsing_channel &operator=(const parsing_channel &) = delete;

    void send(std::span<const std::byte> bytes)
    {
        m_inner->send(bytes);
    }

    void close()
    {
        m_on_protocol_close_cb = nullptr;
        m_on_data_cb           = nullptr;
        m_inner->close();
    }

    endpoint remote_endpoint() const
    {
        return m_inner->remote_endpoint();
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_on_data_cb = std::move(cb);
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_inner->on_closed(std::move(cb));
    }

    void on_error(plexus::detail::move_only_function<void(plexus::io::io_error)> cb)
    {
        m_inner->on_error(std::move(cb));
    }

    void on_protocol_close(plexus::detail::move_only_function<void(wire::close_cause)> cb)
    {
        m_on_protocol_close_cb = std::move(cb);
    }

private:
    std::unique_ptr<Inner> m_inner;
    wire::frame_reassembler m_reassembler;
    plexus::detail::move_only_function<void(wire::close_cause)> m_on_protocol_close_cb;
    plexus::detail::move_only_function<void(std::span<const std::byte>)> m_on_data_cb;

    void parse(std::span<const std::byte> read)
    {
        const wire::feed_result result = m_reassembler.feed(read);
        for(const wire::complete_frame &frame : result.frames)
            if(m_on_data_cb)
                m_on_data_cb(frame.payload);
        if(result.error == wire::feed_error::none)
            return;
        auto report = std::exchange(m_on_protocol_close_cb, nullptr);
        close();
        if(report)
            report(wire::to_close_cause(result.error));
    }
};

// The channel delivers whole frames, so a bad header reaches the session itself.
struct bare_link
{
    using policy    = manual_policy;
    using transport = dialing_transport;

    explicit bare_link(dialing_transport &base)
            : outer(base)
    {
    }

    static std::vector<bytes_t> reads_of(const std::vector<bytes_t> &frames)
    {
        return frames;
    }

    dialing_transport &outer;
};

// The channel's parser meets the bad header and reports it.
struct parsed_link
{
    using policy    = plexus::io::decorating_policy<manual_policy, parsing_channel>;
    using transport = plexus::io::decorating_transport<dialing_transport, manual_policy, parsing_channel>;

    explicit parsed_link(dialing_transport &base)
            : outer(base)
    {
    }

    static std::vector<bytes_t> reads_of(const std::vector<bytes_t> &frames)
    {
        bytes_t joined;
        for(const bytes_t &frame : frames)
            joined.insert(joined.end(), frame.begin(), frame.end());
        return {joined};
    }

    transport outer;
};

struct end_log final : plexus::io::observer
{
    void on_peer_lifecycle(const lifecycle_event &ev) override
    {
        seen.push_back(ev);
    }

    void on_drop(const plexus::io::detail::drop_event &ev) override
    {
        drops.push_back(ev.cause);
    }

    std::vector<lifecycle_edge> edges() const
    {
        std::vector<lifecycle_edge> out;
        for(const lifecycle_event &ev : seen)
            out.push_back(ev.edge);
        return out;
    }

    void clear()
    {
        seen.clear();
        drops.clear();
    }

    std::vector<lifecycle_event> seen;
    std::vector<drop_cause> drops;
};

struct line_log final : plexus::log::logger
{
    void warn(std::string_view line) override
    {
        lines.emplace_back(line);
    }

    std::vector<std::string> lines;
};

inline bytes_t bad_header()
{
    return bytes_t(wire::header_size, std::byte{0xFF});
}

inline bytes_t frame_of(wire::msg_type type, const bytes_t &payload)
{
    return wire::encode_frame({.type = type, .flags = 0, .session_id = 0, .timestamp_ns = 0, .payload_len = payload.size()}, payload);
}

// A dials B. Each end's log hears its own observations.
template<typename Link>
struct closing_pair
{
    using engine_type = plexus::io::routing_engine<typename Link::policy, typename Link::transport, manual_clock>;

    explicit closing_pair(const reconnect_options &redial = forever_cfg())
            : bus()
            , ex(bus)
            , base_a(ex, bus)
            , base_b(ex, bus)
            , link_a(base_a)
            , link_b(base_b)
            , warnings()
            , sink()
            , a(link_a.outer, ex, make_cfg(0xA1), k_long_timeout, redial, k_seed, warnings)
            , b(link_b.outer, ex, make_cfg(0xB2), k_long_timeout, forever_cfg(), k_seed, sink)
            , id_a(make_id(0xA1))
            , id_b(make_id(0xB2))
            , ep_b("inproc", "node-b")
            , log_a()
            , log_b()
    {
        manual_clock::reset();
        a.observation().fanout().add(log_a);
        b.observation().fanout().add(log_b);
        b.links().listen(ep_b);
        a.note_peer(id_b, ep_b);
        a.links().reach_peer(id_b);
    }

    ~closing_pair()
    {
        a.observation().fanout().remove(log_a);
        b.observation().fanout().remove(log_b);
    }

    // The log starts afresh with the session in service.
    void settle()
    {
        ex.drain();
        REQUIRE(connected());
        log_a.clear();
        log_b.clear();
        warnings.lines.clear();
    }

    bool connected()
    {
        return a.sessions().directory().is_connected(id_b) && b.sessions().directory().is_connected(id_a);
    }

    redial_state driver_state()
    {
        return a.sessions().registry().driver_for(id_b).state();
    }

    std::uint32_t attempts()
    {
        return a.sessions().directory().attempt_count(id_b);
    }

    std::size_t dials() const
    {
        return base_a.dialed.size();
    }

    void advance(std::chrono::nanoseconds d)
    {
        manual_clock::advance(d);
        ex.drain();
    }

    // The frames cross as they are, in as few reads as the link can take them.
    void send_to_a(const std::vector<bytes_t> &frames)
    {
        for(const bytes_t &read : Link::reads_of(frames))
            b.sessions().directory().session_for(id_a)->status().msg_peer().channel.send(read);
    }

    void send_to_b(const std::vector<bytes_t> &frames)
    {
        for(const bytes_t &read : Link::reads_of(frames))
            a.sessions().directory().session_for(id_b)->status().msg_peer().channel.send(read);
    }

    // Runs up to and including the turn in which A's session ends.
    void run_until_ended()
    {
        while(a.sessions().directory().is_connected(id_b) && ex.step())
        {
        }
        REQUIRE_FALSE(a.sessions().directory().is_connected(id_b));
    }

    inproc_bus<manual_clock> bus;
    inproc_executor<manual_clock> ex;
    dialing_transport base_a;
    dialing_transport base_b;
    Link link_a;
    Link link_b;
    line_log warnings;
    plexus::log::null_logger sink;
    engine_type a;
    engine_type b;
    plexus::node_id id_a;
    plexus::node_id id_b;
    endpoint ep_b;
    end_log log_a;
    end_log log_b;
};

}

#endif
