#define _GNU_SOURCE

#include "libsyscall_intercept_hook_point.h"

#include <errno.h>
#include <stdatomic.h>
#include <stdint.h>
#include <string.h>
#include <sys/syscall.h>

static _Atomic unsigned long probe_calls;
static _Atomic unsigned long probe_stack_mod16 = 16;

static int probe_hook(long syscall_number,
                      long arg0, long arg1, long arg2, long arg3,
                      long arg4, long arg5, long *result)
{
    (void)arg0;
    (void)arg2;
    (void)arg3;
    (void)arg4;
    (void)arg5;

    if (syscall_number != SYS_openat || arg1 == 0)
        return 1;

    const char *path = (const char *)(uintptr_t)arg1;
    if (strcmp(path, "legofs-sysint-handled") != 0 &&
        strcmp(path, "legofs-sysint-denied") != 0)
        return 1;

    uintptr_t stack_pointer;
    __asm__ volatile("mv %0, sp" : "=r"(stack_pointer));
    atomic_store_explicit(&probe_stack_mod16, stack_pointer & 15U,
                          memory_order_relaxed);
    atomic_fetch_add_explicit(&probe_calls, 1, memory_order_relaxed);

    if (strcmp(path, "legofs-sysint-handled") == 0) {
        *result = 424242;
        return 0;
    }

    *result = -EACCES;
    return 0;
}

unsigned long legofs_probe_calls(void)
{
    return atomic_load_explicit(&probe_calls, memory_order_relaxed);
}

unsigned long legofs_probe_stack_mod16(void)
{
    return atomic_load_explicit(&probe_stack_mod16, memory_order_relaxed);
}

__attribute__((constructor)) static void install_probe(void)
{
    intercept_hook_point = probe_hook;
}
