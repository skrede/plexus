#ifndef HPP_GUARD_TESTS_CONFORMANCE_PREPARED_TRANSPORT_H
#define HPP_GUARD_TESTS_CONFORMANCE_PREPARED_TRANSPORT_H

#include "inproc_adapter.h"

#include "plexus/io/endpoint.h"
#include "plexus/io/dial_token.h"

#include "plexus/io/detail/transport_sinks.h"

#include "plexus/detail/compat.h"

#include <memory>
#include <utility>

namespace conformance_inproc {

struct channel_policy
{
    using byte_channel_type = inproc_adapter::channel_type;
};

// Runs prepare on every channel a decorated in-process transport delivers, before the kit's own sink receives it: the
// step a node's engine performs at the same point, such as installing a session's keys.
template<typename Decorated>
class prepared_transport : public Decorated
{
public:
    using channel_type = typename Decorated::channel_type;
    using dialed_cb    = typename plexus::io::detail::transport_sinks<channel_type>::dialed_cb;

    prepared_transport(inproc_adapter::transport_type &inner, plexus::detail::move_only_function<void(channel_type &)> prepare)
            : Decorated(inner)
            , m_prepare_cb(std::move(prepare))
    {
    }

    void on_accepted(plexus::detail::move_only_function<void(std::unique_ptr<channel_type>)> cb)
    {
        Decorated::on_accepted(
                [this, cb = std::move(cb)](std::unique_ptr<channel_type> channel) mutable
                {
                    m_prepare_cb(*channel);
                    cb(std::move(channel));
                });
    }

    void on_dialed(dialed_cb cb)
    {
        Decorated::on_dialed(
                [this, cb = std::move(cb)](std::unique_ptr<channel_type> channel, const plexus::io::endpoint &ep, plexus::io::dial_token token) mutable
                {
                    m_prepare_cb(*channel);
                    cb(std::move(channel), ep, token);
                });
    }

private:
    plexus::detail::move_only_function<void(channel_type &)> m_prepare_cb;
};

}

#endif
