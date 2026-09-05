#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include "arch/riscv/stackless_exit.h"

int main(void)
{
    const unsigned char padded[] = {
        0x93, 0x08, 0x70, 0x0d, 0x13, 0, 0, 0, 0x73, 0, 0, 0,
        0x93, 0x08, 0xd0, 0x05, 0x13, 0, 0, 0, 0x73, 0, 0, 0
    };
    const unsigned char upstream[] = {
        0x93, 0x08, 0x70, 0x0d, 0x73, 0, 0, 0,
        0x93, 0x08, 0xd0, 0x05, 0x73, 0, 0, 0
    };
    const unsigned char *patterns[] = {padded, upstream};
    const size_t lengths[] = {sizeof(padded), sizeof(upstream)};
    const size_t calls[][2] = {{8, 20}, {4, 12}};
    for (size_t p = 0; p < 2; ++p) {
        unsigned char image[64] = {0};
        const size_t base = 2; // instructions need not be 4-byte aligned
        memcpy(image + base, patterns[p], lengths[p]);
        for (size_t site = 0; site < sizeof(image); ++site)
            assert(riscv_stackless_exit_site(image, sizeof(image), site) ==
                   (site == base + calls[p][0] || site == base + calls[p][1]));
        for (size_t length = 0; length < base + lengths[p]; ++length)
            for (size_t c = 0; c < 2; ++c)
                assert(!riscv_stackless_exit_site(image, length, base + calls[p][c]));
        for (size_t byte = 0; byte < lengths[p]; ++byte) {
            image[base + byte] ^= 1;
            for (size_t c = 0; c < 2; ++c)
                assert(!riscv_stackless_exit_site(image, sizeof(image), base + calls[p][c]));
            image[base + byte] ^= 1;
        }
        assert(!riscv_stackless_exit_site(image, sizeof(image), SIZE_MAX));
    }
    assert(!riscv_stackless_exit_site(NULL, 0, 0));
    puts("stackless_exit_recognizer=PASS");
    return 0;
}
