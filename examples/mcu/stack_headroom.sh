# Sourced by the on-board gates. assert_stack_headroom reads the plexus task's configured stack from the project's
# app_main.cpp and the lowest `stack_hwm=<bytes>` the device printed (uxTaskGetStackHighWaterMark reports bytes on
# ESP-IDF), and fails when the device printed no reading or the lowest leaves under 15 percent of the stack free.

assert_stack_headroom() {   # $1=device-log  $2=app_main.cpp
    local stack min
    stack="$(sed -nE 's/.*constexpr std::uint32_t k_plexus_task_stack = ([0-9]+).*/\1/p' "$2")"
    stack="${stack%%$'\n'*}"
    if [[ -z "${stack}" ]]; then
        echo "stack headroom: no k_plexus_task_stack in $2"
        return 1
    fi
    min="$(grep -aoE 'stack_hwm=[0-9]+' "$1" | cut -d= -f2 | sort -n | head -n 1 || true)"
    if [[ -z "${min}" ]]; then
        echo "stack headroom: the device printed no stack_hwm reading ($1)"
        return 1
    fi
    echo "stack headroom: min ${min} of ${stack} bytes ($((100 * min / stack))%)"
    if ((100 * min < 15 * stack)); then
        echo "stack headroom: under the 15% floor ($1)"
        return 1
    fi
}
