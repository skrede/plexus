#ifndef HPP_GUARD_PLEXUS_IO_TRANSPORT_BACKEND_H
#define HPP_GUARD_PLEXUS_IO_TRANSPORT_BACKEND_H

#include "plexus/io/endpoint.h"
#include "plexus/io/io_error.h"
#include "plexus/io/dial_token.h"
#include "plexus/io/accept_config.h"
#include "plexus/io/bound_endpoint.h"

#include "plexus/policy.h"

#include "plexus/detail/compat.h"

#include <memory>
#include <utility>
#include <concepts>

namespace plexus::io {

using post_fn = plexus::detail::move_only_function<void(plexus::detail::move_only_function<void()>)>;

// on_dialed/on_dial_failed carry the dialed endpoint as the correlation key: a node
// driving many concurrent dials over ONE transport routes each completion back to its
// slot by endpoint, since a real async transport completes dials out of order.
// Either sink may take the dial's token as a trailing argument.
// on_accepted carries no endpoint (an inbound channel is not correlated to a dial).
// A handler may close or destroy its transport, but must not touch the transport or its own captures afterwards: the
// transport invokes the stored handler in place, so destroying the transport destroys the running handler.
// cancel_dial and close() end each pending dial they reach by reporting it once as operation_aborted, never in place. No
// other dial failure carries that error, so an owner that canceled a dial may ignore it.
// on_closed is posted, never invoked in place: once when everything close() ended has completed, and once for each
// handler installed after that.
template<typename T, typename Channel>
concept transport_verbs = requires(T &t, const io::endpoint &ep, plexus::detail::move_only_function<void(std::unique_ptr<Channel>)> on_acc,
                                   plexus::detail::move_only_function<void(std::unique_ptr<Channel>, const io::endpoint &)> on_ch,
                                   plexus::detail::move_only_function<void(std::unique_ptr<Channel>, const io::endpoint &, dial_token)> on_ch_token,
                                   plexus::detail::move_only_function<void(const io::endpoint &, io_error)> on_dfail,
                                   plexus::detail::move_only_function<void(const io::endpoint &, io_error, dial_token)> on_dfail_token,
                                   plexus::detail::move_only_function<void(io_error)> on_err, plexus::detail::move_only_function<void()> on_closed, const io::accept_config &cfg) {
    { t.listen(ep) } -> std::same_as<io::listen_result>;
    t.on_accepted(std::move(on_acc));
    { t.dial(ep) } -> std::same_as<void>;
    requires requires { t.on_dialed(std::move(on_ch)); } || requires { t.on_dialed(std::move(on_ch_token)); };
    requires requires { t.on_dial_failed(std::move(on_dfail)); } || requires { t.on_dial_failed(std::move(on_dfail_token)); };
    t.on_error(std::move(on_err));
    t.cancel_dial(ep);
    t.set_accept_config(cfg);
    t.on_closed(std::move(on_closed));
    { t.close() } -> std::same_as<void>;
};

template<typename T, typename Policy>
concept transport_backend = plexus::Policy<Policy> && transport_verbs<T, typename Policy::byte_channel_type>;

}

#endif
