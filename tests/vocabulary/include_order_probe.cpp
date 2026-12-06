#include "plexus/detail/compat.h"

int main()
{
    plexus::detail::move_only_function<void()> fn{[] {}};
    fn();
    return fn ? 0 : 1;
}
