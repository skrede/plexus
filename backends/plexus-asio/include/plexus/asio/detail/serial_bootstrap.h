#ifndef HPP_GUARD_PLEXUS_ASIO_DETAIL_SERIAL_BOOTSTRAP_H
#define HPP_GUARD_PLEXUS_ASIO_DETAIL_SERIAL_BOOTSTRAP_H

#include "plexus/stream/serial_frame.h"

#include "plexus/wire_bytes.h"

#include "plexus/wire/frame.h"

#include "plexus/detail/compat.h"

#include <span>
#include <array>
#include <memory>
#include <vector>
#include <cstddef>
#include <utility>

namespace plexus::asio::detail {

// plaintext_bootstrap plus the serial framing on egress. submit admits the serial header, the payload and the CRC32C
// trailer as one atomic unit, so a full egress queue never leaves part of a frame on the wire; the gather limit may
// split a unit across write turns, which is harmless on an ordered byte stream. arm_on_accept does NOT start a read
// loop: serial_channel owns and starts the inbound CRC verify+resync loop after its derived members are constructed.
template<typename Stream>
class serial_bootstrap
{
    struct envelope
    {
        std::array<std::byte, plexus::stream::serial_header_size> header;
        std::array<std::byte, plexus::stream::serial_trailer_size> trailer;
    };

public:
    serial_bootstrap()
            : m_on_release_cb()
            , m_on_shutdown_cb()
    {
    }

    template<typename Io>
    static Stream make_stream(Io &io)
    {
        return Stream{io};
    }

    template<typename Io, typename Socket>
    static Stream make_stream(Io &, Socket connected)
    {
        return Stream{std::move(connected)};
    }

    template<typename Channel>
    void submit(Channel &c, std::span<const std::byte> data)
    {
        const auto payload = data.subspan(plexus::wire::header_size);
        auto owner         = std::make_shared<std::vector<std::byte>>(payload.begin(), payload.end());
        enqueue_framed(c, data.first<plexus::wire::header_size>(), plexus::wire_bytes<>{std::span<const std::byte>{*owner}, owner});
    }

    template<typename Channel>
    void submit(Channel &c, plexus::wire_bytes<> data)
    {
        const std::span<const std::byte> framed = data;
        enqueue_framed(c, framed.first<plexus::wire::header_size>(), plexus::wire_bytes<>{framed.subspan(plexus::wire::header_size), data.owner()});
    }

    template<typename Channel>
    void arm_on_accept(Channel &c)
    {
        c.mark_open();
    }

    void reset() noexcept
    {
        if(auto cb = std::exchange(m_on_release_cb, nullptr))
            cb();
    }

    void on_release(plexus::detail::move_only_function<void()> cb)
    {
        m_on_release_cb = std::move(cb);
    }

    void on_shutdown(plexus::detail::move_only_function<void()> cb)
    {
        m_on_shutdown_cb = std::move(cb);
    }

    void shut_down()
    {
        m_on_release_cb = nullptr;
        if(auto cb = std::exchange(m_on_shutdown_cb, nullptr))
            cb();
    }

private:
    plexus::detail::move_only_function<void()> m_on_release_cb;
    plexus::detail::move_only_function<void()> m_on_shutdown_cb;

    // The header and trailer share one heap node so they stay resident across the gather-write.
    template<typename Channel>
    static void enqueue_framed(Channel &c, std::span<const std::byte, plexus::wire::header_size> wire_header, plexus::wire_bytes<> payload)
    {
        const auto header = plexus::stream::encode_serial_header(wire_header);
        auto owner        = std::make_shared<const envelope>(envelope{header, plexus::stream::crc_trailer(header, payload)});
        plexus::wire_bytes<> head{std::span<const std::byte>{owner->header}, owner};
        // MSVC may move owner into the by-value parameter before reading owner->trailer, so take the view first.
        const std::span<const std::byte> trailer_view{owner->trailer};
        plexus::wire_bytes<> tail{trailer_view, std::move(owner)};
        std::array<plexus::wire_bytes<>, 3> nodes{std::move(head), std::move(payload), std::move(tail)};
        c.enqueue_egress_unit(nodes);
    }
};

}

#endif
