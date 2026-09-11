#include <errno.h>
#include <dirent.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/syscall.h>
#include <unistd.h>
#define REQUIRE(expr) do { if (!(expr)) { fprintf(stderr, "preload stage line=%d errno=%d\n", __LINE__, errno); return 1; } } while (0)
static int advice_call(int fd, off_t offset, off_t length, int advice, int expected) {
    errno = EDOM;
    int result = posix_fadvise(fd, offset, length, advice);
    REQUIRE(result == expected && errno == EDOM);
    errno = EDOM;
    long raw = syscall(SYS_fadvise64, fd, offset, length, advice);
    REQUIRE(expected == 0 ? raw == 0 && errno == EDOM : raw == -1 && errno == expected);
    return 0;
}

static int advice_hints(int fd) {
    const int hints[] = {POSIX_FADV_NORMAL, POSIX_FADV_RANDOM, POSIX_FADV_SEQUENTIAL,
                         POSIX_FADV_WILLNEED, POSIX_FADV_DONTNEED, POSIX_FADV_NOREUSE};
    for (size_t i = 0; i < sizeof hints / sizeof hints[0]; ++i) {
        REQUIRE(advice_call(fd, 0, 0, hints[i], 0) == 0);
        REQUIRE(advice_call(fd, 7, 3, hints[i], 0) == 0);
    }
    REQUIRE(advice_call(fd, -1, 0, POSIX_FADV_NORMAL, 0) == 0);
    REQUIRE(advice_call(fd, INT64_MAX, INT64_MAX, POSIX_FADV_DONTNEED, 0) == 0);
    REQUIRE(advice_call(fd, 0, -1, POSIX_FADV_NORMAL, EINVAL) == 0);
    REQUIRE(advice_call(fd, 0, 0, -1, EINVAL) == 0);
    REQUIRE(advice_call(fd, 0, 0, 6, EINVAL) == 0);
    return 0;
}

int main(int argc, char **argv) {
    REQUIRE(argc == 2);
    char *allocation = malloc(64 * 1024 * 1024);
    REQUIRE(allocation != NULL);
    memset(allocation, 0x5a, 64 * 1024 * 1024);
    free(allocation);
    char dir[4096], src[4096], dst[4096];
    REQUIRE(snprintf(dir, sizeof dir, "%s/directory", argv[1]) < sizeof dir);
    REQUIRE(snprintf(src, sizeof src, "%s/directory/file", argv[1]) < sizeof src);
    REQUIRE(snprintf(dst, sizeof dst, "%s/directory/renamed", argv[1]) < sizeof dst);
    REQUIRE(mkdir(dir, 0700) == 0);
    REQUIRE(access(dir, F_OK) == 0);
    REQUIRE(access(dir, R_OK | W_OK | X_OK) == 0);
    REQUIRE(access(src, F_OK) == -1 && errno == ENOENT);
    REQUIRE(access(dir, 8) == -1 && errno == EINVAL);
    DIR *directory = opendir(dir);
    REQUIRE(directory != NULL);
    int directory_fd = dirfd(directory);
    REQUIRE(advice_hints(directory_fd) == 0);
    REQUIRE(fcntl(directory_fd, F_GETFD) == FD_CLOEXEC);
    int alias = dup(directory_fd);
    REQUIRE(alias >= 0 && fcntl(alias, F_GETFD) == 0);
    REQUIRE(fcntl(alias, F_SETFD, FD_CLOEXEC) == 0);
    REQUIRE(fcntl(directory_fd, F_GETFD) == FD_CLOEXEC);
    REQUIRE(close(alias) == 0);
    int dots = 0;
    struct dirent *entry;
    errno = 0;
    while ((entry = readdir(directory)) != NULL) {
        REQUIRE(strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0);
        ++dots;
    }
    REQUIRE(errno == 0 && dots == 2);
    REQUIRE(closedir(directory) == 0);
    char *canonical = realpath(dir, NULL);
    REQUIRE(canonical != NULL && strcmp(canonical, dir) == 0);
    free(canonical);
    REQUIRE(realpath(src, NULL) == NULL && errno == ENOENT);
    char raw[4096];
    REQUIRE(snprintf(raw, sizeof raw, "%s/raw-\xff", dir) < sizeof raw);
    REQUIRE(mkdir(raw, 0700) == 0);
    canonical = realpath(raw, NULL);
    REQUIRE(canonical != NULL && strcmp(canonical, raw) == 0);
    free(canonical);
    REQUIRE(rmdir(raw) == 0);
    struct statvfs space;
    REQUIRE(statvfs(dir, &space) == 0);
    REQUIRE(space.f_blocks > 0 && space.f_bsize == 4096 && space.f_bfree <= space.f_blocks);
    unsigned long total_blocks = space.f_blocks;
    REQUIRE(statvfs(src, &space) == -1 && errno == ENOENT);
    int fd = open(src, O_CREAT | O_EXCL | O_RDWR, 0600);
    REQUIRE(fd >= 0);
    REQUIRE(access(src, R_OK | W_OK) == 0);
    REQUIRE(access(src, X_OK) == -1 && errno == EACCES);
    REQUIRE(fstatvfs(fd, &space) == 0);
    REQUIRE(space.f_blocks == total_blocks);
    const char payload[] = "actual preload namespace";
    REQUIRE(write(fd, payload, sizeof payload) == sizeof payload);
    REQUIRE(advice_hints(fd) == 0);
    REQUIRE(lseek(fd, 0, SEEK_CUR) == sizeof payload);
    REQUIRE(system("sync") == 0);
    REQUIRE(lseek(fd, 0, SEEK_SET) == 0);
    char buffer[sizeof payload];
    REQUIRE(read(fd, buffer, sizeof buffer) == sizeof buffer);
    REQUIRE(memcmp(payload, buffer, sizeof buffer) == 0);
    REQUIRE(fsync(fd) == 0);
    REQUIRE(rename(src, dst) == 0);
    struct stat st;
    REQUIRE(stat(dst, &st) == 0 && st.st_size == sizeof payload);
    REQUIRE(unlink(dst) == 0);
    REQUIRE(fstat(fd, &st) == 0 && st.st_nlink == 0);
    int file_alias = dup(fd);
    REQUIRE(file_alias >= 0);
    REQUIRE(close(fd) == 0);
    REQUIRE(advice_call(fd, 0, 0, POSIX_FADV_DONTNEED, EBADF) == 0);
    REQUIRE(advice_hints(file_alias) == 0);
    REQUIRE(pread(file_alias, buffer, sizeof buffer, 0) == sizeof buffer);
    REQUIRE(memcmp(payload, buffer, sizeof buffer) == 0);
    REQUIRE(close(file_alias) == 0);
    REQUIRE(advice_call(file_alias, 0, 0, POSIX_FADV_NORMAL, EBADF) == 0);
    REQUIRE(advice_call(-1, 0, 0, POSIX_FADV_NORMAL, EBADF) == 0);
    int pipe_fds[2];
    REQUIRE(pipe(pipe_fds) == 0);
    REQUIRE(advice_call(pipe_fds[0], 0, 0, POSIX_FADV_NORMAL, ESPIPE) == 0);
    REQUIRE(close(pipe_fds[0]) == 0 && close(pipe_fds[1]) == 0);
    FILE *host_file = tmpfile();
    REQUIRE(host_file != NULL);
    REQUIRE(advice_call(fileno(host_file), 0, 0, POSIX_FADV_DONTNEED, 0) == 0);
    REQUIRE(advice_call(fileno(host_file), 0, 0, -1, EINVAL) == 0);
    REQUIRE(fclose(host_file) == 0);
    REQUIRE(rmdir(dir) == 0);
    puts("namespace-preload=accepted");
    return 0;
}
