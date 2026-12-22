#ifndef HPP_GUARD_PLEXUS_ASIO_DETAIL_LISTEN_ADDRESS_OPTION_H
#define HPP_GUARD_PLEXUS_ASIO_DETAIL_LISTEN_ADDRESS_OPTION_H

#include <asio/ip/tcp.hpp>

#include <asio/detail/socket_option.hpp>

#include <system_error>

namespace plexus::asio::detail {

// Microsoft, "Using SO_REUSEADDR and SO_EXCLUSIVEADDRUSE": on Windows a second SO_REUSEADDR bind overtakes a port in
// use, while SO_EXCLUSIVEADDRUSE makes it fail; elsewhere SO_REUSEADDR only permits a rebind across TIME_WAIT.
inline void set_listen_address_option(::asio::ip::tcp::acceptor &acceptor, std::error_code &ec)
{
#if defined(_WIN32)
    acceptor.set_option(::asio::detail::socket_option::boolean<SOL_SOCKET, SO_EXCLUSIVEADDRUSE>(true), ec);
#else
    acceptor.set_option(::asio::socket_base::reuse_address(true), ec);
#endif
}

}

#endif
