#ifndef HPP_GUARD_TESTS_CONFORMANCE_CONFORMANCE_ADAPTERS_H
#define HPP_GUARD_TESTS_CONFORMANCE_CONFORMANCE_ADAPTERS_H

#include "model_adapter.h"
#include "inproc_adapter.h"

#include <tuple>

// Catch2 names each instantiation by its index here, so adapters are only ever appended: the ones every platform
// builds first, then the POSIX-only ones.
using in_tree_adapters = std::tuple<conformance_model::model_adapter<conformance_model::model_flaw::none>, conformance_inproc::inproc_adapter>;

#endif
