#ifndef HPP_GUARD_TESTS_INTEGRATION_RECORDING_TEST_CAPTURE_SESSION_COMMON_H
#define HPP_GUARD_TESTS_INTEGRATION_RECORDING_TEST_CAPTURE_SESSION_COMMON_H

#include "recorded_stream.h"
#include "in_memory_byte_sink.h"

#include "plexus/node.h"
#include "plexus/expected.h"
#include "plexus/recorder.h"
#include "plexus/publisher.h"
#include "plexus/subscriber.h"
#include "plexus/wire_bytes.h"
#include "plexus/typed_codec.h"
#include "plexus/node_options.h"
#include "plexus/recording_qos.h"
#include "plexus/wire_capture_qos.h"

#include "plexus/io/capture_policy.h"
#include "plexus/io/recording_channel.h"
#include "plexus/io/wire_capturing_transport.h"

#include "plexus/inproc/inproc_bus.h"
#include "plexus/inproc/inproc_policy.h"
#include "plexus/inproc/inproc_executor.h"
#include "plexus/inproc/inproc_transport.h"

#include "plexus/discovery/static_discovery.h"

#include <catch2/catch_test_macros.hpp>

#include <span>
#include <chrono>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <system_error>

namespace capture_session_fixture {

using plexus::inproc::inproc_bus;
using plexus::inproc::inproc_policy;
using plexus::inproc::inproc_executor;
using plexus::inproc::inproc_transport;
using plexus::discovery::static_discovery;

using plexus::io::wire_capturing_policy;
using plexus::io::wire_capturing_transport;

using wire_policy    = wire_capturing_policy<inproc_policy>;
using wire_transport = wire_capturing_transport<inproc_transport<>, inproc_policy>;

using bare_node = plexus::node<inproc_policy, inproc_transport<>>;
using wire_node = plexus::node<wire_policy, wire_transport>;

struct reading
{
    std::uint32_t value{};
};

struct reading_codec
{
    using value_type = reading;

    plexus::wire_bytes<> encode(const reading &v) const
    {
        auto owner = std::make_shared<std::vector<std::byte>>(4);
        for(int i = 0; i < 4; ++i)
            (*owner)[i] = static_cast<std::byte>((v.value >> (8 * i)) & 0xff);
        std::span<const std::byte> view{owner->data(), owner->size()};
        return plexus::wire_bytes<>{view, std::move(owner)};
    }

    plexus::expected<void, std::error_code> decode(std::span<const std::byte> bytes, reading &out) const
    {
        if(bytes.size() != 4)
            return plexus::expected<void, std::error_code>{plexus::unexpect, std::make_error_code(std::errc::invalid_argument)};
        std::uint32_t v = 0;
        for(int i = 0; i < 4; ++i)
            v |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(bytes[i])) << (8 * i);
        out.value = v;
        return {};
    }

    plexus::type_identity type_info() const
    {
        return {0x9A9A0001u, "reading"};
    }
};

static_assert(plexus::typed_codec<reading_codec>);

using typed_publisher  = plexus::publisher<reading_codec>;
using typed_subscriber = plexus::subscriber<reading_codec>;

inline plexus::node_id make_id(std::uint8_t seed)
{
    plexus::node_id id{};
    id[0] = std::byte{seed};
    return id;
}

inline plexus::node_options base_opts(plexus::wire_capture_qos wire = {})
{
    plexus::node_options opts;
    opts.reconnect    = plexus::io::reconnect_options{std::chrono::milliseconds(50), std::chrono::milliseconds(2000), std::nullopt, std::nullopt};
    opts.redial_seed  = 0xD00Du;
    opts.dial_eagerly = true;
    opts.wire         = wire;
    return opts;
}

inline plexus::typed_publisher_options payload_capture_opts()
{
    plexus::typed_publisher_options popts;
    popts.capture = plexus::recording_qos{.fidelity = plexus::io::capture_fidelity::payload};
    return popts;
}

struct bare_pair
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    static_discovery disc{{}};
    inproc_transport<> consumer_tp{ex, bus};
    inproc_transport<> producer_tp{ex, bus};
    bare_node consumer{ex, disc, make_id(0x0A), consumer_tp, base_opts()};
    bare_node producer{ex, disc, make_id(0x0B), producer_tp, base_opts()};

    void listen()
    {
        consumer.listen({"inproc", "host-a:5000"});
        producer.listen({"inproc", "host-b:6000"});
        ex.drain();
    }
};

inline void publish_reading(typed_publisher &pub, std::uint32_t value)
{
    auto loan = pub.borrow();
    REQUIRE(loan);
    loan->value = value;
    pub.publish(std::move(loan));
}

inline void publish_readings(typed_publisher &pub, inproc_executor<> &ex, int count)
{
    for(int i = 0; i < count; ++i)
    {
        publish_reading(pub, static_cast<std::uint32_t>(i));
        ex.drain();
    }
}

inline std::vector<std::byte> capture_session(int count, plexus::wire_crypto_position position = plexus::wire_crypto_position::cleartext)
{
    inproc_bus<> bus;
    inproc_executor<> ex{bus};
    static_discovery disc{{}};

    inproc_transport<> consumer_tp{ex, bus};
    inproc_transport<> producer_inner{ex, bus};
    wire_transport producer_tp{producer_inner};

    bare_node consumer{ex, disc, make_id(0x0A), consumer_tp, base_opts()};
    wire_node producer{ex, disc, make_id(0x0B), producer_tp, base_opts({.enabled = true, .position = position})};

    in_memory_byte_sink sink;
    auto recorder = producer.record(sink);

    consumer.listen({"inproc", "host-a:5000"});
    producer.listen({"inproc", "host-b:6000"});
    ex.drain();

    typed_subscriber sub{consumer, "telemetry", [](const reading &) {}};
    typed_publisher pub{producer, "telemetry", plexus::typed_publisher_options{}, reading_codec{}};
    ex.drain();

    publish_readings(pub, ex, count);
    drain_recorder(recorder);

    const auto span = sink.bytes();
    return std::vector<std::byte>(span.begin(), span.end());
}

}

#endif
