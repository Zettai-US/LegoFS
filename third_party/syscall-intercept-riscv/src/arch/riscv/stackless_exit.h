/* SPDX-License-Identifier: BSD-3-Clause */
#ifndef LEGOFS_RISCV_STACKLESS_EXIT_H
#define LEGOFS_RISCV_STACKLESS_EXIT_H

#include <stdbool.h>
#include <stddef.h>
#include <string.h>

/* musl __unmapself: li a7,215; [nop]; ecall; li a7,93; [nop]; ecall.
 * The first syscall can unmap both stack and TLS. No C wrapper, trampoline
 * spill or second interception entry is safe afterward. Keep BOTH ecalls
 * native, including the failure return from munmap consumed by SYS_exit.
 *
 * This is an exact instruction-sequence exception, not a syscall-number or
 * pathname bypass. Ordinary munmap/exit and all filesystem calls retain their
 * hooks. Recognize upstream and our fixed-patch-padded musl sequence, with
 * bounds checked before every byte read. O(1) work per candidate site.
 */
static inline bool
riscv_stackless_exit_site(const unsigned char *text, size_t size, size_t site)
{
    static const unsigned char padded[] = {
        0x93, 0x08, 0x70, 0x0d, 0x13, 0x00, 0x00, 0x00,
        0x73, 0x00, 0x00, 0x00, 0x93, 0x08, 0xd0, 0x05,
        0x13, 0x00, 0x00, 0x00, 0x73, 0x00, 0x00, 0x00
    };
    static const unsigned char upstream[] = {
        0x93, 0x08, 0x70, 0x0d, 0x73, 0x00, 0x00, 0x00,
        0x93, 0x08, 0xd0, 0x05, 0x73, 0x00, 0x00, 0x00
    };
    const unsigned char *patterns[] = {padded, upstream};
    const size_t lengths[] = {sizeof(padded), sizeof(upstream)};
    const size_t offsets[][2] = {{8, 20}, {4, 12}};
    for (size_t pattern = 0; pattern < 2; ++pattern) {
        for (size_t call = 0; call < 2; ++call) {
            if (site < offsets[pattern][call]) continue;
            size_t begin = site - offsets[pattern][call];
            if (begin <= size && lengths[pattern] <= size - begin &&
                memcmp(text + begin, patterns[pattern], lengths[pattern]) == 0)
                return true;
        }
    }
    return false;
}
#endif
