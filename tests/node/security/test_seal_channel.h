#ifndef HPP_GUARD_TESTS_NODE_SECURITY_TEST_SEAL_CHANNEL_H
#define HPP_GUARD_TESTS_NODE_SECURITY_TEST_SEAL_CHANNEL_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/security_event.h"

#include "plexus/io/security/session_keys.h"

#include "plexus/io/detail/drop_event.h"

#include "plexus/wire/close_cause.h"

#include "plexus/detail/compat.h"

#include <span>
#include <memory>
#include <vector>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <optional>
#include <functional>

namespace node_security_fixture {

// A sealable decorator that seals nothing: engage records the keys it was handed, so a node's wiring is observable
// without a crypto backend. It has no object lane, as a real seal has none. Every live instance is listed in live().
template<typename Inner>
class test_seal_channel
{
public:
    explicit test_seal_channel(std::unique_ptr<Inner> inner)
            : m_inner(std::move(inner))
            , m_keys()
            , m_engages(0)
            , m_on_security_cb()
    {
        live().push_back(std::ref(*this));
    }

    test_seal_channel(const test_seal_channel &)            = delete;
    test_seal_channel &operator=(const test_seal_channel &) = delete;

    ~test_seal_channel()
    {
        std::erase_if(live(), [this](const std::reference_wrapper<test_seal_channel> &c) { return &c.get() == this; });
    }

    static std::vector<std::reference_wrapper<test_seal_channel>> &live()
    {
        static std::vector<std::reference_wrapper<test_seal_channel>> channels;
        return channels;
    }

    bool engage(const plexus::io::security::session_keys &keys)
    {
        m_keys = keys;
        ++m_engages;
        return true;
    }

    std::int32_t engages() const noexcept
    {
        return m_engages;
    }

    const std::optional<plexus::io::security::session_keys> &keys() const noexcept
    {
        return m_keys;
    }

    void send(std::span<const std::byte> bytes)
    {
        m_inner->send(bytes);
    }

    void close()
    {
        m_inner->close();
    }

    plexus::io::endpoint remote_endpoint() const
    {
        return m_inner->remote_endpoint();
    }

    void on_data(plexus::detail::move_only_function<void(std::span<const std::byte>)> cb)
    {
        m_inner->on_data(std::move(cb));
    }

    void on_closed(plexus::detail::move_only_function<void()> cb)
    {
        m_inner->on_closed(std::move(cb));
    }

    void on_error(plexus::detail::move_only_function<void(plexus::io::io_error)> cb)
    {
        m_inner->on_error(std::move(cb));
    }

    void on_protocol_close(plexus::detail::move_only_function<void(plexus::wire::close_cause)> cb)
    {
        m_inner->on_protocol_close(std::move(cb));
    }

    void on_drop(plexus::detail::move_only_function<void(const plexus::io::detail::drop_event &)> cb)
        requires requires(Inner &i, plexus::detail::move_only_function<void(const plexus::io::detail::drop_event &)> c) { i.on_drop(std::move(c)); }
    {
        m_inner->on_drop(std::move(cb));
    }

    void on_security(plexus::detail::move_only_function<void(const plexus::io::security_event &)> cb)
    {
        m_on_security_cb = std::move(cb);
    }

    void raise_security(const plexus::io::security_event &ev)
    {
        if(m_on_security_cb)
            m_on_security_cb(ev);
    }

private:
    std::unique_ptr<Inner> m_inner;
    std::optional<plexus::io::security::session_keys> m_keys;
    std::int32_t m_engages;
    plexus::detail::move_only_function<void(const plexus::io::security_event &)> m_on_security_cb;
};

}

#endif
