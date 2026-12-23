#ifndef HPP_GUARD_TESTS_CONFORMANCE_CONFORMANCE_ADAPTERS_H
#define HPP_GUARD_TESTS_CONFORMANCE_CONFORMANCE_ADAPTERS_H

#include "mux_adapter.h"
#include "model_adapter.h"
#include "inproc_adapter.h"
#include "decorator_adapter.h"

#if defined(PLEXUS_HAVE_ASIO)
    #include "stream_adapters.h"
#endif

#if defined(PLEXUS_HAVE_CRYPTO)
    #include "tls_adapter.h"
    #include "sealing_adapter.h"
#endif

#if defined(PLEXUS_HAVE_ASIO) && !defined(_WIN32)
    #include "serial_adapter.h"
#endif

#if defined(PLEXUS_HAVE_LWIP_HOST_RIG)
    #include "lwip_adapter.h"
#endif

#include <tuple>
#include <utility>

template<typename... Lists>
using adapter_lists = decltype(std::tuple_cat(std::declval<Lists>()...));

#if defined(PLEXUS_HAVE_ASIO)
using asio_portable_adapters = std::tuple<conformance_stream::tcp_adapter>;
#else
using asio_portable_adapters = std::tuple<>;
#endif

#if defined(PLEXUS_HAVE_CRYPTO)
using crypto_portable_adapters  = std::tuple<conformance_tls::tls_adapter>;
using sealing_portable_adapters = std::tuple<conformance_sealing::sealing_adapter>;
#else
using crypto_portable_adapters  = std::tuple<>;
using sealing_portable_adapters = std::tuple<>;
#endif

using decorator_portable_adapters = std::tuple<conformance_decorator::decorator_adapter>;
using mux_portable_adapters       = std::tuple<conformance_mux::mux_adapter>;

#if defined(PLEXUS_HAVE_ASIO) && !defined(_WIN32)
using asio_posix_adapters = std::tuple<conformance_stream::unix_adapter, conformance_serial::serial_adapter>;
#else
using asio_posix_adapters = std::tuple<>;
#endif

#if defined(PLEXUS_HAVE_LWIP_HOST_RIG)
using lwip_posix_adapters = std::tuple<conformance_lwip::lwip_adapter>;
#else
using lwip_posix_adapters = std::tuple<>;
#endif

// Catch2 names each instantiation by its index here, so adapters are only ever appended: the ones every platform
// builds first, then the POSIX-only ones. A backend the build leaves out contributes an empty list.
using in_tree_adapters =
        adapter_lists<std::tuple<conformance_model::model_adapter<conformance_model::model_flaw::none>, conformance_inproc::inproc_adapter>, asio_portable_adapters,
                      crypto_portable_adapters, decorator_portable_adapters, sealing_portable_adapters, mux_portable_adapters, asio_posix_adapters, lwip_posix_adapters>;

#endif
