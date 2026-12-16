#ifndef HPP_GUARD_TESTS_SHM_COMMON_FORKED_CHILD_H
#define HPP_GUARD_TESTS_SHM_COMMON_FORKED_CHILD_H

#include <sys/mman.h>
#include <sys/wait.h>

#include <new>

namespace plexus::testing {

// An anonymous MAP_SHARED block a forked child inherits, so parent and child coordinate through its atomics.
template<typename Block>
Block *map_shared_block()
{
    void *p = ::mmap(nullptr, sizeof(Block), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    return p == MAP_FAILED ? nullptr : ::new(p) Block{};
}

inline int wait_child(pid_t pid)
{
    int status = 0;
    while(::waitpid(pid, &status, 0) < 0)
        ;
    return status;
}

}

#endif
