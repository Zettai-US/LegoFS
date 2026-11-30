#define _GNU_SOURCE

#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

#define HANDLED_ITERATIONS 1000

typedef unsigned long (*probe_getter)(void);

static probe_getter load_getter(const char *name)
{
    dlerror();
    probe_getter getter = (probe_getter)dlsym(RTLD_DEFAULT, name);
    const char *error = dlerror();
    if (error != NULL) {
        fprintf(stderr, "dlsym %s: %s\n", name, error);
        exit(2);
    }
    return getter;
}

int main(void)
{
    probe_getter get_calls = load_getter("legofs_probe_calls");
    probe_getter get_stack_mod16 = load_getter("legofs_probe_stack_mod16");

    for (int index = 0; index < HANDLED_ITERATIONS; ++index) {
        errno = 0;
        int result = openat(AT_FDCWD, "legofs-sysint-handled", O_RDONLY);
        if (result != 424242 || errno != 0) {
            fprintf(stderr,
                    "handled iteration=%d result=%d errno=%d expected=424242/0\n",
                    index, result, errno);
            return 3;
        }
    }

    errno = 0;
    int result = openat(AT_FDCWD, "legofs-sysint-denied", O_RDONLY);
    if (result != -1 || errno != EACCES) {
        fprintf(stderr, "denied result=%d errno=%d expected=-1/%d\n",
                result, errno, EACCES);
        return 4;
    }

    int null_fd = open("/dev/null", O_RDONLY);
    if (null_fd < 0) {
        perror("open /dev/null");
        return 5;
    }
    if (close(null_fd) != 0) {
        perror("close /dev/null");
        return 6;
    }

    unsigned long calls = get_calls();
    unsigned long stack_mod16 = get_stack_mod16();
    printf("handled=%d denied=1 calls=%lu stack_mod16=%lu\n",
           HANDLED_ITERATIONS, calls, stack_mod16);

    if (calls != HANDLED_ITERATIONS + 1UL) {
        fprintf(stderr, "hook call count mismatch: %lu\n", calls);
        return 7;
    }
    if (stack_mod16 == 0)
        return 0;

    fprintf(stderr, "hook stack is not 16-byte aligned: remainder=%lu\n",
            stack_mod16);
    return 8;
}
