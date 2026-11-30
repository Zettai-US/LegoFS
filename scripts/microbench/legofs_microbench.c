#define _POSIX_C_SOURCE 200809L

#include <dirent.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <pthread.h>
#include <sched.h>
#include <stdbool.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

#define MAX_WORKERS 8U
#define MAX_LIVE_BYTES (32ULL * 1024ULL * 1024ULL)
#define MAX_FILES 4096U
#define MAX_SAMPLES 65536U
#define MAX_PATH_DEPTH 16U
#define DEFAULT_TIMEOUT_SECONDS 10U
#define SMALL_FILE_BYTES 3901ULL

typedef int (*worker_interception_api_fn)(void);

static worker_interception_api_fn worker_interception_api;
static void *worker_interception_handle;

enum scenario {
    SCENARIO_UNSET = 0,
    SCENARIO_SEQ_WRITE,
    SCENARIO_SEQ_READ,
    SCENARIO_RAND_WRITE,
    SCENARIO_RAND_READ,
    SCENARIO_MD_PRIVATE,
    SCENARIO_SMALL_SHARED,
    SCENARIO_WALK,
};

struct config {
    enum scenario scenario;
    char root[PATH_MAX];
    unsigned workers;
    uint64_t bytes_per_worker;
    size_t transfer_bytes;
    uint64_t operations_per_worker;
    unsigned files_per_worker;
    unsigned depth;
    unsigned fanout;
    uint64_t seed;
    bool fsync_each;
    bool require_thread_intercept;
};

struct result {
    const char *scenario;
    unsigned workers;
    uint64_t operations;
    uint64_t bytes;
    double elapsed_seconds;
    double throughput_mib_s;
    double iops;
    double latency_avg_us;
    double latency_p50_us;
    double latency_p95_us;
    double latency_p99_us;
    uint64_t failures;
    uint64_t checksum;
};

struct start_gate {
    atomic_uint ready;
    atomic_bool start;
};

struct worker_context {
    const struct config *config;
    struct start_gate *gate;
    const char *namespace_path;
    char path[PATH_MAX];
    unsigned worker_id;
    int fd;
    uint64_t slots_per_worker;
    uint64_t expected_walk_entries;
    uint64_t *last_random_write;
    uint64_t *samples;
    size_t sample_capacity;
    size_t sample_count;
    uint64_t operations;
    uint64_t bytes;
    uint64_t failures;
    uint64_t checksum;
};

static const char *scenario_name(enum scenario scenario)
{
    switch (scenario) {
    case SCENARIO_SEQ_WRITE:
        return "seq-write";
    case SCENARIO_SEQ_READ:
        return "seq-read";
    case SCENARIO_RAND_WRITE:
        return "rand-write";
    case SCENARIO_RAND_READ:
        return "rand-read";
    case SCENARIO_MD_PRIVATE:
        return "md-private";
    case SCENARIO_SMALL_SHARED:
        return "small-shared";
    case SCENARIO_WALK:
        return "walk";
    case SCENARIO_UNSET:
        break;
    }
    return "unknown";
}

static enum scenario parse_scenario(const char *value)
{
    if (strcmp(value, "seq-write") == 0) {
        return SCENARIO_SEQ_WRITE;
    }
    if (strcmp(value, "seq-read") == 0) {
        return SCENARIO_SEQ_READ;
    }
    if (strcmp(value, "rand-write") == 0) {
        return SCENARIO_RAND_WRITE;
    }
    if (strcmp(value, "rand-read") == 0) {
        return SCENARIO_RAND_READ;
    }
    if (strcmp(value, "md-private") == 0) {
        return SCENARIO_MD_PRIVATE;
    }
    if (strcmp(value, "small-shared") == 0) {
        return SCENARIO_SMALL_SHARED;
    }
    if (strcmp(value, "walk") == 0) {
        return SCENARIO_WALK;
    }
    return SCENARIO_UNSET;
}

static void print_usage(FILE *stream, const char *program)
{
    fprintf(stream,
            "Usage: %s --scenario NAME --root PATH [OPTIONS]\n"
            "\n"
            "Scenarios:\n"
            "  seq-write     aligned sequential writes to private files\n"
            "  seq-read      aligned sequential reads from private files\n"
            "  rand-write    deterministic random writes to one shared file\n"
            "  rand-read     deterministic random reads from one shared file\n"
            "  md-private    create, stat, and unlink in private directories\n"
            "  small-shared  3,901-byte files in one shared directory\n"
            "  walk          bounded directory-tree traversal\n"
            "\n"
            "Options:\n"
            "  --workers N                 worker threads (maximum 8)\n"
            "  --bytes-per-worker N        live data assigned to each worker\n"
            "  --transfer-bytes N          bytes per data operation\n"
            "  --operations-per-worker N   random operations per worker\n"
            "  --files-per-worker N        metadata files per worker\n"
            "  --depth N                   walk depth (maximum 16)\n"
            "  --fanout N                  walk fanout\n"
            "  --seed N                    deterministic random seed\n"
            "  --fsync-each                 fsync after each write\n"
            "  --require-thread-intercept   require LegoFS worker opt-in API\n"
            "  --help                       show this help\n"
            "\n"
            "Hard limits: 32 MiB live data, 4,096 files, 65,536 latency "
            "samples, and %u seconds per runner invocation.\n",
            program, DEFAULT_TIMEOUT_SECONDS);
}

static bool parse_u64(const char *option, const char *value, uint64_t *out)
{
    char *end = NULL;
    unsigned long long parsed;

    if (value[0] == '\0' || value[0] == '-') {
        fprintf(stderr, "%s requires a non-negative integer\n", option);
        return false;
    }
    errno = 0;
    parsed = strtoull(value, &end, 10);
    if (errno == ERANGE || end == value || *end != '\0') {
        fprintf(stderr, "%s requires a non-negative integer\n", option);
        return false;
    }
    *out = (uint64_t)parsed;
    return true;
}

static bool checked_mul_u64(uint64_t left, uint64_t right, uint64_t *out)
{
    if (left != 0 && right > UINT64_MAX / left) {
        return false;
    }
    *out = left * right;
    return true;
}

static bool checked_add_u64(uint64_t left, uint64_t right, uint64_t *out)
{
    if (right > UINT64_MAX - left) {
        return false;
    }
    *out = left + right;
    return true;
}

static bool parse_unsigned_option(const char *option, const char *value,
                                  unsigned *out)
{
    uint64_t parsed;

    if (!parse_u64(option, value, &parsed)) {
        return false;
    }
    if (parsed > UINT_MAX) {
        fprintf(stderr, "%s is too large\n", option);
        return false;
    }
    *out = (unsigned)parsed;
    return true;
}

static bool parse_size_option(const char *option, const char *value,
                              size_t *out)
{
    uint64_t parsed;

    if (!parse_u64(option, value, &parsed)) {
        return false;
    }
    if (parsed > SIZE_MAX) {
        fprintf(stderr, "%s is too large\n", option);
        return false;
    }
    *out = (size_t)parsed;
    return true;
}

static bool consume_value(int argc, char **argv, int *index,
                          const char *option, const char **value)
{
    if (*index + 1 >= argc) {
        fprintf(stderr, "%s requires a value\n", option);
        return false;
    }
    *index += 1;
    *value = argv[*index];
    return true;
}

static bool count_walk_entries(const struct config *config, uint64_t *out)
{
    uint64_t directories_at_level = 1;
    uint64_t total_directories = 1;
    unsigned level;

    for (level = 0; level < config->depth; ++level) {
        if (!checked_mul_u64(directories_at_level, config->fanout,
                             &directories_at_level) ||
            !checked_add_u64(total_directories, directories_at_level,
                             &total_directories)) {
            return false;
        }
    }
    return checked_mul_u64(total_directories, 2, out);
}

static int validate_config(const struct config *config)
{
    struct stat root_stat;
    uint64_t aggregate = 0;
    uint64_t file_count = 0;
    uint64_t sample_count = 0;
    uint64_t operations = 0;

    if (config->scenario == SCENARIO_UNSET) {
        fprintf(stderr, "--scenario is required and must be valid\n");
        return -1;
    }
    if (config->root[0] != '/') {
        fprintf(stderr, "--root must be an absolute existing directory\n");
        return -1;
    }
    if (stat(config->root, &root_stat) != 0 || !S_ISDIR(root_stat.st_mode)) {
        fprintf(stderr, "--root must be an absolute existing directory\n");
        return -1;
    }
    if (config->workers < 1 || config->workers > MAX_WORKERS) {
        fprintf(stderr, "workers must be between 1 and 8\n");
        return -1;
    }
    if (config->transfer_bytes == 0) {
        fprintf(stderr, "transfer bytes must be greater than zero\n");
        return -1;
    }
    if (config->depth > MAX_PATH_DEPTH) {
        fprintf(stderr, "depth must be between 0 and 16\n");
        return -1;
    }

    switch (config->scenario) {
    case SCENARIO_SEQ_WRITE:
    case SCENARIO_SEQ_READ:
    case SCENARIO_RAND_WRITE:
    case SCENARIO_RAND_READ:
        if (config->bytes_per_worker == 0 ||
            config->transfer_bytes > config->bytes_per_worker) {
            fprintf(stderr,
                    "data scenarios require bytes per worker to be at least "
                    "one transfer\n");
            return -1;
        }
        if ((config->scenario == SCENARIO_RAND_WRITE ||
             config->scenario == SCENARIO_RAND_READ) &&
            config->operations_per_worker == 0) {
            fprintf(stderr,
                    "random scenarios require at least one operation per "
                    "worker\n");
            return -1;
        }
        if (!checked_mul_u64(config->workers, config->bytes_per_worker,
                             &aggregate)) {
            aggregate = UINT64_MAX;
        }
        file_count = config->scenario == SCENARIO_SEQ_WRITE ||
                             config->scenario == SCENARIO_SEQ_READ
                         ? config->workers
                         : 1;
        if (config->scenario == SCENARIO_SEQ_WRITE ||
            config->scenario == SCENARIO_SEQ_READ) {
            operations = config->bytes_per_worker / config->transfer_bytes;
            if (config->bytes_per_worker % config->transfer_bytes != 0) {
                ++operations;
            }
        } else {
            operations = config->operations_per_worker;
        }
        if (!checked_mul_u64(config->workers, operations, &sample_count)) {
            sample_count = UINT64_MAX;
        }
        break;
    case SCENARIO_MD_PRIVATE:
        if (config->files_per_worker == 0) {
            fprintf(stderr, "metadata scenarios require at least one file\n");
            return -1;
        }
        if (!checked_mul_u64(config->workers, config->files_per_worker,
                             &file_count) ||
            !checked_mul_u64(file_count, 4, &sample_count)) {
            file_count = UINT64_MAX;
            sample_count = UINT64_MAX;
        }
        break;
    case SCENARIO_SMALL_SHARED:
        if (config->files_per_worker == 0) {
            fprintf(stderr, "metadata scenarios require at least one file\n");
            return -1;
        }
        if (!checked_mul_u64(config->workers, config->files_per_worker,
                             &file_count) ||
            !checked_mul_u64(file_count, SMALL_FILE_BYTES, &aggregate) ||
            !checked_mul_u64(file_count, 9, &sample_count)) {
            file_count = UINT64_MAX;
            aggregate = UINT64_MAX;
            sample_count = UINT64_MAX;
        }
        break;
    case SCENARIO_WALK:
        if (config->depth > 0 && config->fanout == 0) {
            fprintf(stderr, "walk fanout must be greater than zero\n");
            return -1;
        }
        if (!count_walk_entries(config, &file_count) ||
            !checked_mul_u64(file_count, config->workers, &sample_count)) {
            file_count = UINT64_MAX;
            sample_count = UINT64_MAX;
        }
        break;
    case SCENARIO_UNSET:
        return -1;
    }

    if (aggregate > MAX_LIVE_BYTES) {
        fprintf(stderr,
                "aggregate live data exceeds 33554432 bytes\n");
        return -1;
    }
    if (file_count > MAX_FILES) {
        fprintf(stderr, "file count exceeds 4096\n");
        return -1;
    }
    if (sample_count > MAX_SAMPLES) {
        fprintf(stderr, "latency sample count exceeds 65536\n");
        return -1;
    }
    return 0;
}

int parse_config(int argc, char **argv, struct config *out)
{
    int index;

    *out = (struct config){
        .scenario = SCENARIO_UNSET,
        .workers = 1,
        .bytes_per_worker = 4ULL * 1024ULL * 1024ULL,
        .transfer_bytes = 2U * 1024U * 1024U,
        .operations_per_worker = 64,
        .files_per_worker = 128,
        .depth = 3,
        .fanout = 2,
        .seed = 1,
        .fsync_each = false,
        .require_thread_intercept = false,
    };

    for (index = 1; index < argc; ++index) {
        const char *option = argv[index];
        const char *value;

        if (strcmp(option, "--help") == 0) {
            print_usage(stdout, argv[0]);
            return 1;
        }
        if (strcmp(option, "--fsync-each") == 0) {
            out->fsync_each = true;
            continue;
        }
        if (strcmp(option, "--require-thread-intercept") == 0) {
            out->require_thread_intercept = true;
            continue;
        }
        if (!consume_value(argc, argv, &index, option, &value)) {
            return -1;
        }
        if (strcmp(option, "--scenario") == 0) {
            out->scenario = parse_scenario(value);
        } else if (strcmp(option, "--root") == 0) {
            if (strlen(value) >= sizeof(out->root)) {
                fprintf(stderr, "--root is too long\n");
                return -1;
            }
            memcpy(out->root, value, strlen(value) + 1);
        } else if (strcmp(option, "--workers") == 0) {
            if (!parse_unsigned_option(option, value, &out->workers)) {
                return -1;
            }
        } else if (strcmp(option, "--bytes-per-worker") == 0) {
            if (!parse_u64(option, value, &out->bytes_per_worker)) {
                return -1;
            }
        } else if (strcmp(option, "--transfer-bytes") == 0) {
            if (!parse_size_option(option, value, &out->transfer_bytes)) {
                return -1;
            }
        } else if (strcmp(option, "--operations-per-worker") == 0) {
            if (!parse_u64(option, value, &out->operations_per_worker)) {
                return -1;
            }
        } else if (strcmp(option, "--files-per-worker") == 0) {
            if (!parse_unsigned_option(option, value,
                                       &out->files_per_worker)) {
                return -1;
            }
        } else if (strcmp(option, "--depth") == 0) {
            if (!parse_unsigned_option(option, value, &out->depth)) {
                return -1;
            }
        } else if (strcmp(option, "--fanout") == 0) {
            if (!parse_unsigned_option(option, value, &out->fanout)) {
                return -1;
            }
        } else if (strcmp(option, "--seed") == 0) {
            if (!parse_u64(option, value, &out->seed)) {
                return -1;
            }
        } else {
            fprintf(stderr, "unknown option: %s\n", option);
            return -1;
        }
    }

    return validate_config(out);
}

static int monotonic_ns(uint64_t *out)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
        return -1;
    }
    *out = (uint64_t)now.tv_sec * 1000000000ULL + (uint64_t)now.tv_nsec;
    return 0;
}

static uint64_t mix64(uint64_t value)
{
    value ^= value >> 30;
    value *= 0xbf58476d1ce4e5b9ULL;
    value ^= value >> 27;
    value *= 0x94d049bb133111ebULL;
    return value ^ (value >> 31);
}

static uint64_t pattern_word(uint64_t seed, unsigned worker,
                             uint64_t operation, uint64_t offset)
{
    return mix64(seed ^ ((uint64_t)worker + 1) * 0x9e3779b97f4a7c15ULL ^
                 (operation + 1) * 0xd1b54a32d192ed03ULL ^ offset);
}

static void fill_pattern(unsigned char *buffer, size_t length, uint64_t seed,
                         unsigned worker, uint64_t operation, uint64_t offset)
{
    size_t index = 0;

    while (index < length) {
        uint64_t word =
            pattern_word(seed, worker, operation, offset + (uint64_t)index);
        unsigned byte;

        for (byte = 0; byte < sizeof(word) && index < length;
             ++byte, ++index) {
            buffer[index] = (unsigned char)(word >> (byte * 8));
        }
    }
}

static bool verify_pattern(const unsigned char *buffer, size_t length,
                           uint64_t seed, unsigned worker,
                           uint64_t operation, uint64_t offset)
{
    size_t index = 0;

    while (index < length) {
        uint64_t word =
            pattern_word(seed, worker, operation, offset + (uint64_t)index);
        unsigned byte;

        for (byte = 0; byte < sizeof(word) && index < length;
             ++byte, ++index) {
            if (buffer[index] != (unsigned char)(word >> (byte * 8))) {
                return false;
            }
        }
    }
    return true;
}

static uint64_t checksum_buffer(const unsigned char *buffer, size_t length,
                                uint64_t tag)
{
    uint64_t hash = 1469598103934665603ULL ^ tag;
    size_t index;

    for (index = 0; index < length; ++index) {
        hash ^= buffer[index];
        hash *= 1099511628211ULL;
    }
    return mix64(hash);
}

static uint64_t xorshift64(uint64_t *state)
{
    uint64_t value = *state;

    if (value == 0) {
        value = 0x2545f4914f6cdd1dULL;
    }
    value ^= value << 13;
    value ^= value >> 7;
    value ^= value << 17;
    *state = value;
    return value;
}

static int full_pwrite(int fd, const void *buffer, size_t length, off_t offset)
{
    const unsigned char *cursor = buffer;
    size_t completed = 0;

    while (completed < length) {
        ssize_t written = pwrite(fd, cursor + completed, length - completed,
                                 offset + (off_t)completed);

        if (written < 0 && errno == EINTR) {
            continue;
        }
        if (written <= 0) {
            return -1;
        }
        completed += (size_t)written;
    }
    return 0;
}

static int full_pread(int fd, void *buffer, size_t length, off_t offset)
{
    unsigned char *cursor = buffer;
    size_t completed = 0;

    while (completed < length) {
        ssize_t read_bytes = pread(fd, cursor + completed, length - completed,
                                   offset + (off_t)completed);

        if (read_bytes < 0 && errno == EINTR) {
            continue;
        }
        if (read_bytes <= 0) {
            return -1;
        }
        completed += (size_t)read_bytes;
    }
    return 0;
}

static ssize_t timed_pwrite(int fd, const void *buffer, size_t length,
                            off_t offset)
{
    ssize_t written;

    do {
        written = pwrite(fd, buffer, length, offset);
    } while (written < 0 && errno == EINTR);
    return written;
}

static ssize_t timed_pread(int fd, void *buffer, size_t length, off_t offset)
{
    ssize_t read_bytes;

    do {
        read_bytes = pread(fd, buffer, length, offset);
    } while (read_bytes < 0 && errno == EINTR);
    return read_bytes;
}

static void wait_for_start(struct worker_context *worker)
{
    atomic_fetch_add_explicit(&worker->gate->ready, 1, memory_order_release);
    while (!atomic_load_explicit(&worker->gate->start,
                                 memory_order_acquire)) {
        sched_yield();
    }
}

static void record_success(struct worker_context *worker, uint64_t started,
                           uint64_t finished, size_t bytes, uint64_t tag,
                           const unsigned char *buffer)
{
    if (finished < started || worker->sample_count >= worker->sample_capacity) {
        ++worker->failures;
        return;
    }
    worker->samples[worker->sample_count++] = finished - started;
    ++worker->operations;
    worker->bytes += bytes;
    worker->checksum += checksum_buffer(buffer, bytes, tag);
}

static void run_sequential_worker(struct worker_context *worker,
                                  unsigned char *buffer)
{
    const struct config *config = worker->config;
    uint64_t remaining = config->bytes_per_worker;
    uint64_t operation = 0;
    uint64_t offset = 0;

    while (remaining > 0) {
        size_t length = remaining < config->transfer_bytes
                            ? (size_t)remaining
                            : config->transfer_bytes;
        uint64_t started = 0;
        uint64_t finished = 0;
        ssize_t transferred;
        bool success;

        if (config->scenario == SCENARIO_SEQ_WRITE) {
            fill_pattern(buffer, length, config->seed, worker->worker_id,
                         operation, offset);
        }
        if (monotonic_ns(&started) != 0) {
            ++worker->failures;
            break;
        }
        if (config->scenario == SCENARIO_SEQ_WRITE) {
            transferred = timed_pwrite(worker->fd, buffer, length,
                                       (off_t)offset);
            success = transferred == (ssize_t)length;
            if (success && config->fsync_each && fsync(worker->fd) != 0) {
                success = false;
            }
        } else {
            transferred = timed_pread(worker->fd, buffer, length,
                                      (off_t)offset);
            success = transferred == (ssize_t)length;
        }
        if (monotonic_ns(&finished) != 0) {
            ++worker->failures;
            break;
        }
        if (success && config->scenario == SCENARIO_SEQ_READ) {
            success = verify_pattern(buffer, length, config->seed,
                                     worker->worker_id, operation, offset);
        }
        if (!success) {
            ++worker->failures;
        } else {
            record_success(worker, started, finished, length,
                           offset ^ operation, buffer);
        }
        remaining -= length;
        offset += length;
        ++operation;
    }
}

static void run_random_worker(struct worker_context *worker,
                              unsigned char *buffer)
{
    const struct config *config = worker->config;
    uint64_t state =
        config->seed ^ ((uint64_t)worker->worker_id + 1) *
                           0x9e3779b97f4a7c15ULL;
    uint64_t operation;

    for (operation = 0; operation < config->operations_per_worker;
         ++operation) {
        uint64_t local_slot = xorshift64(&state) % worker->slots_per_worker;
        uint64_t global_slot =
            local_slot * config->workers + worker->worker_id;
        uint64_t offset = global_slot * config->transfer_bytes;
        uint64_t started = 0;
        uint64_t finished = 0;
        ssize_t transferred;
        bool success;

        if (config->scenario == SCENARIO_RAND_WRITE) {
            fill_pattern(buffer, config->transfer_bytes, config->seed,
                         worker->worker_id, operation, offset);
        }
        if (monotonic_ns(&started) != 0) {
            ++worker->failures;
            break;
        }
        if (config->scenario == SCENARIO_RAND_WRITE) {
            transferred = timed_pwrite(worker->fd, buffer,
                                       config->transfer_bytes, (off_t)offset);
            success = transferred == (ssize_t)config->transfer_bytes;
            if (success) {
                worker->last_random_write[local_slot] = operation;
            }
            if (success && config->fsync_each && fsync(worker->fd) != 0) {
                success = false;
            }
        } else {
            transferred = timed_pread(worker->fd, buffer,
                                      config->transfer_bytes, (off_t)offset);
            success = transferred == (ssize_t)config->transfer_bytes;
        }
        if (monotonic_ns(&finished) != 0) {
            ++worker->failures;
            break;
        }
        if (success && config->scenario == SCENARIO_RAND_READ) {
            success = verify_pattern(buffer, config->transfer_bytes,
                                     config->seed, worker->worker_id,
                                     local_slot, offset);
        }
        if (!success) {
            ++worker->failures;
        } else {
            record_success(worker, started, finished, config->transfer_bytes,
                           offset ^ operation, buffer);
        }
    }
}

static bool worker_interception_api_available(void)
{
    return worker_interception_api != NULL;
}

static void resolve_worker_interception_api(void)
{
    worker_interception_handle = dlopen(NULL, RTLD_NOW);
    if (worker_interception_handle == NULL) {
        return;
    }
    worker_interception_api = (worker_interception_api_fn)dlsym(
        worker_interception_handle,
        "legofs_enable_intercept_for_current_thread");
}

static bool enable_worker_interception(const struct config *config)
{
    if (!config->require_thread_intercept) {
        return true;
    }
    return worker_interception_api_available() &&
           worker_interception_api() != 0;
}

static void *data_worker_main(void *argument)
{
    struct worker_context *worker = argument;
    unsigned char *buffer = malloc(worker->config->transfer_bytes);
    bool interception_ready = enable_worker_interception(worker->config);

    if (buffer == NULL) {
        ++worker->failures;
    }
    if (!interception_ready) {
        ++worker->failures;
    }
    if (interception_ready) {
        worker->fd = open(worker->path, O_RDWR);
        if (worker->fd < 0) {
            ++worker->failures;
        }
    }
    wait_for_start(worker);
    if (buffer != NULL && interception_ready && worker->fd >= 0) {
        if (worker->config->scenario == SCENARIO_SEQ_WRITE ||
            worker->config->scenario == SCENARIO_SEQ_READ) {
            run_sequential_worker(worker, buffer);
        } else {
            run_random_worker(worker, buffer);
        }
    }
    if (worker->fd >= 0 && close(worker->fd) != 0) {
        ++worker->failures;
    }
    worker->fd = -1;
    free(buffer);
    return NULL;
}

static int make_data_namespace(const struct config *config, char *path,
                               size_t path_size)
{
    int length = snprintf(path, path_size, "%s/.legofs-microbench-%ld-%s",
                          config->root, (long)getpid(),
                          scenario_name(config->scenario));

    if (length < 0 || (size_t)length >= path_size) {
        fprintf(stderr, "microbenchmark namespace path is too long\n");
        return -1;
    }
    if (mkdir(path, 0700) != 0) {
        fprintf(stderr, "cannot create microbenchmark namespace %s: %s\n",
                path, strerror(errno));
        return -1;
    }
    return 0;
}

static int data_file_path(char *path, size_t path_size,
                          const char *namespace_path, unsigned worker)
{
    int length = snprintf(path, path_size, "%s/worker-%u.data",
                          namespace_path, worker);

    if (length < 0 || (size_t)length >= path_size) {
        fprintf(stderr, "microbenchmark data path is too long\n");
        return -1;
    }
    return 0;
}

static int shared_file_path(char *path, size_t path_size,
                            const char *namespace_path)
{
    int length = snprintf(path, path_size, "%s/shared.data", namespace_path);

    if (length < 0 || (size_t)length >= path_size) {
        fprintf(stderr, "microbenchmark shared path is too long\n");
        return -1;
    }
    return 0;
}

static int fill_sequential_file(const struct config *config, int fd,
                                unsigned worker)
{
    unsigned char *buffer = malloc(config->transfer_bytes);
    uint64_t remaining = config->bytes_per_worker;
    uint64_t operation = 0;
    uint64_t offset = 0;
    int status = 0;

    if (buffer == NULL) {
        return -1;
    }
    while (remaining > 0) {
        size_t length = remaining < config->transfer_bytes
                            ? (size_t)remaining
                            : config->transfer_bytes;

        fill_pattern(buffer, length, config->seed, worker, operation, offset);
        if (full_pwrite(fd, buffer, length, (off_t)offset) != 0) {
            status = -1;
            break;
        }
        remaining -= length;
        offset += length;
        ++operation;
    }
    free(buffer);
    return status;
}

static int prepare_sequential_files(const struct config *config,
                                    const char *namespace_path, int *fds)
{
    unsigned worker;

    for (worker = 0; worker < config->workers; ++worker) {
        char path[PATH_MAX];

        if (data_file_path(path, sizeof(path), namespace_path, worker) != 0) {
            return -1;
        }
        fds[worker] = open(path, O_CREAT | O_EXCL | O_RDWR, 0600);
        if (fds[worker] < 0) {
            fprintf(stderr, "cannot create %s: %s\n", path, strerror(errno));
            return -1;
        }
        if (config->scenario == SCENARIO_SEQ_READ &&
            fill_sequential_file(config, fds[worker], worker) != 0) {
            fprintf(stderr, "cannot prepare sequential data in %s: %s\n",
                    path, strerror(errno));
            return -1;
        }
    }
    return 0;
}

static int prepare_random_file(const struct config *config,
                               const char *namespace_path, int *fd_out,
                               uint64_t *slots_per_worker_out)
{
    char path[PATH_MAX];
    unsigned char *buffer = NULL;
    uint64_t slots_per_worker =
        config->bytes_per_worker / config->transfer_bytes;
    uint64_t local_slot;
    int fd = -1;

    if (shared_file_path(path, sizeof(path), namespace_path) != 0) {
        return -1;
    }
    fd = open(path, O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd < 0) {
        fprintf(stderr, "cannot create %s: %s\n", path, strerror(errno));
        return -1;
    }
    buffer = malloc(config->transfer_bytes);
    if (buffer == NULL) {
        close(fd);
        return -1;
    }
    for (local_slot = 0; local_slot < slots_per_worker; ++local_slot) {
        unsigned worker;

        for (worker = 0; worker < config->workers; ++worker) {
            uint64_t global_slot =
                local_slot * config->workers + worker;
            uint64_t offset = global_slot * config->transfer_bytes;

            fill_pattern(buffer, config->transfer_bytes, config->seed, worker,
                         local_slot, offset);
            if (full_pwrite(fd, buffer, config->transfer_bytes,
                            (off_t)offset) != 0) {
                fprintf(stderr, "cannot prepare random data in %s: %s\n",
                        path, strerror(errno));
                free(buffer);
                close(fd);
                return -1;
            }
        }
    }
    free(buffer);
    *fd_out = fd;
    *slots_per_worker_out = slots_per_worker;
    return 0;
}

static int verify_sequential_writes(const struct config *config,
                                    const int *fds)
{
    unsigned char *buffer = malloc(config->transfer_bytes);
    unsigned worker;
    int status = 0;

    if (buffer == NULL) {
        return -1;
    }
    for (worker = 0; worker < config->workers && status == 0; ++worker) {
        uint64_t remaining = config->bytes_per_worker;
        uint64_t operation = 0;
        uint64_t offset = 0;

        while (remaining > 0) {
            size_t length = remaining < config->transfer_bytes
                                ? (size_t)remaining
                                : config->transfer_bytes;

            if (full_pread(fds[worker], buffer, length, (off_t)offset) != 0 ||
                !verify_pattern(buffer, length, config->seed, worker,
                                operation, offset)) {
                status = -1;
                break;
            }
            remaining -= length;
            offset += length;
            ++operation;
        }
    }
    free(buffer);
    return status;
}

static int verify_random_writes(const struct config *config, int fd,
                                const struct worker_context *workers,
                                uint64_t slots_per_worker)
{
    unsigned char *buffer = malloc(config->transfer_bytes);
    unsigned worker;
    int status = 0;

    if (buffer == NULL) {
        return -1;
    }
    for (worker = 0; worker < config->workers && status == 0; ++worker) {
        uint64_t local_slot;

        for (local_slot = 0; local_slot < slots_per_worker; ++local_slot) {
            uint64_t operation = workers[worker].last_random_write[local_slot];
            uint64_t global_slot;
            uint64_t offset;

            if (operation == UINT64_MAX) {
                continue;
            }
            global_slot = local_slot * config->workers + worker;
            offset = global_slot * config->transfer_bytes;
            if (full_pread(fd, buffer, config->transfer_bytes,
                           (off_t)offset) != 0 ||
                !verify_pattern(buffer, config->transfer_bytes, config->seed,
                                worker, operation, offset)) {
                status = -1;
                break;
            }
        }
    }
    free(buffer);
    return status;
}

static int compare_u64(const void *left, const void *right)
{
    const uint64_t left_value = *(const uint64_t *)left;
    const uint64_t right_value = *(const uint64_t *)right;

    return (left_value > right_value) - (left_value < right_value);
}

static double percentile_us(const uint64_t *samples, size_t count,
                            unsigned percentile)
{
    size_t rank;

    if (count == 0) {
        return 0.0;
    }
    rank = (count * percentile + 99) / 100;
    return (double)samples[rank - 1] / 1000.0;
}

static void aggregate_data_result(const struct config *config,
                                  struct worker_context *workers,
                                  uint64_t elapsed_ns, struct result *result)
{
    uint64_t samples[MAX_SAMPLES];
    size_t sample_count = 0;
    long double latency_sum = 0.0L;
    unsigned worker;

    for (worker = 0; worker < config->workers; ++worker) {
        size_t sample;

        result->operations += workers[worker].operations;
        result->bytes += workers[worker].bytes;
        result->failures += workers[worker].failures;
        result->checksum += workers[worker].checksum;
        for (sample = 0; sample < workers[worker].sample_count; ++sample) {
            samples[sample_count++] = workers[worker].samples[sample];
            latency_sum += workers[worker].samples[sample];
        }
    }
    qsort(samples, sample_count, sizeof(samples[0]), compare_u64);
    result->elapsed_seconds = (double)elapsed_ns / 1000000000.0;
    if (result->elapsed_seconds > 0.0) {
        result->throughput_mib_s =
            ((double)result->bytes / (1024.0 * 1024.0)) /
            result->elapsed_seconds;
        result->iops =
            (double)result->operations / result->elapsed_seconds;
    }
    if (sample_count > 0) {
        result->latency_avg_us =
            (double)(latency_sum / sample_count) / 1000.0;
        result->latency_p50_us = percentile_us(samples, sample_count, 50);
        result->latency_p95_us = percentile_us(samples, sample_count, 95);
        result->latency_p99_us = percentile_us(samples, sample_count, 99);
    }
}

static void cleanup_data_namespace(const struct config *config,
                                   const char *namespace_path, int *fds,
                                   int *shared_fd, struct result *result)
{
    unsigned worker;

    for (worker = 0; worker < config->workers; ++worker) {
        if (fds != NULL && fds[worker] >= 0) {
            if (close(fds[worker]) != 0) {
                ++result->failures;
            }
            fds[worker] = -1;
        }
    }
    if (*shared_fd >= 0) {
        if (close(*shared_fd) != 0) {
            ++result->failures;
        }
        *shared_fd = -1;
    }
    if (config->scenario == SCENARIO_SEQ_WRITE ||
        config->scenario == SCENARIO_SEQ_READ) {
        for (worker = 0; worker < config->workers; ++worker) {
            char path[PATH_MAX];

            if (data_file_path(path, sizeof(path), namespace_path, worker) !=
                    0 ||
                (unlink(path) != 0 && errno != ENOENT)) {
                ++result->failures;
            }
        }
    } else {
        char path[PATH_MAX];

        if (shared_file_path(path, sizeof(path), namespace_path) != 0 ||
            (unlink(path) != 0 && errno != ENOENT)) {
            ++result->failures;
        }
    }
    if (rmdir(namespace_path) != 0 && errno != ENOENT) {
        ++result->failures;
    }
}

static int run_data_scenario(const struct config *config,
                             struct result *result)
{
    char namespace_path[PATH_MAX];
    struct worker_context *workers = NULL;
    pthread_t *threads = NULL;
    struct start_gate gate;
    int *fds = NULL;
    int shared_fd = -1;
    uint64_t slots_per_worker = 0;
    uint64_t started = 0;
    uint64_t finished = 0;
    unsigned created = 0;
    unsigned worker;
    bool namespace_created = false;
    bool timing_started = false;

    if (make_data_namespace(config, namespace_path, sizeof(namespace_path)) !=
        0) {
        ++result->failures;
        return -1;
    }
    namespace_created = true;
    workers = calloc(config->workers, sizeof(*workers));
    threads = calloc(config->workers, sizeof(*threads));
    fds = malloc(config->workers * sizeof(*fds));
    if (fds != NULL) {
        for (worker = 0; worker < config->workers; ++worker) {
            fds[worker] = -1;
        }
    }
    if (workers == NULL || threads == NULL || fds == NULL) {
        fprintf(stderr, "cannot allocate microbenchmark worker state\n");
        ++result->failures;
        goto cleanup;
    }
    if (config->scenario == SCENARIO_SEQ_WRITE ||
        config->scenario == SCENARIO_SEQ_READ) {
        if (prepare_sequential_files(config, namespace_path, fds) != 0) {
            ++result->failures;
            goto cleanup;
        }
    } else if (prepare_random_file(config, namespace_path, &shared_fd,
                                   &slots_per_worker) != 0) {
        ++result->failures;
        goto cleanup;
    }
    if (config->scenario == SCENARIO_SEQ_WRITE ||
        config->scenario == SCENARIO_SEQ_READ) {
        for (worker = 0; worker < config->workers; ++worker) {
            if (close(fds[worker]) != 0) {
                ++result->failures;
                goto cleanup;
            }
            fds[worker] = -1;
        }
    } else {
        if (close(shared_fd) != 0) {
            ++result->failures;
            goto cleanup;
        }
        shared_fd = -1;
    }

    atomic_init(&gate.ready, 0);
    atomic_init(&gate.start, false);
    for (worker = 0; worker < config->workers; ++worker) {
        size_t sample_capacity;

        if (config->scenario == SCENARIO_SEQ_WRITE ||
            config->scenario == SCENARIO_SEQ_READ) {
            sample_capacity =
                (size_t)(config->bytes_per_worker / config->transfer_bytes +
                         (config->bytes_per_worker % config->transfer_bytes !=
                          0));
        } else {
            sample_capacity = (size_t)config->operations_per_worker;
        }
        workers[worker] = (struct worker_context){
            .config = config,
            .gate = &gate,
            .worker_id = worker,
            .fd = -1,
            .slots_per_worker = slots_per_worker,
            .sample_capacity = sample_capacity,
        };
        if ((config->scenario == SCENARIO_SEQ_WRITE ||
             config->scenario == SCENARIO_SEQ_READ
                 ? data_file_path(workers[worker].path,
                                  sizeof(workers[worker].path), namespace_path,
                                  worker)
                 : shared_file_path(workers[worker].path,
                                    sizeof(workers[worker].path),
                                    namespace_path)) != 0) {
            ++result->failures;
            goto cleanup;
        }
        workers[worker].samples =
            calloc(sample_capacity, sizeof(*workers[worker].samples));
        if (config->scenario == SCENARIO_RAND_WRITE) {
            uint64_t slot;

            workers[worker].last_random_write =
                malloc((size_t)slots_per_worker *
                       sizeof(*workers[worker].last_random_write));
            if (workers[worker].last_random_write != NULL) {
                for (slot = 0; slot < slots_per_worker; ++slot) {
                    workers[worker].last_random_write[slot] = UINT64_MAX;
                }
            }
        }
        if (workers[worker].samples == NULL ||
            (config->scenario == SCENARIO_RAND_WRITE &&
             workers[worker].last_random_write == NULL)) {
            fprintf(stderr, "cannot allocate bounded latency state\n");
            ++result->failures;
            goto cleanup;
        }
    }
    for (worker = 0; worker < config->workers; ++worker) {
        int error =
            pthread_create(&threads[worker], NULL, data_worker_main,
                           &workers[worker]);

        if (error != 0) {
            fprintf(stderr, "cannot create worker %u: %s\n", worker,
                    strerror(error));
            ++result->failures;
            break;
        }
        ++created;
    }
    while (atomic_load_explicit(&gate.ready, memory_order_acquire) < created) {
        sched_yield();
    }
    if (monotonic_ns(&started) == 0) {
        timing_started = true;
    } else {
        ++result->failures;
    }
    atomic_store_explicit(&gate.start, true, memory_order_release);
    for (worker = 0; worker < created; ++worker) {
        int error = pthread_join(threads[worker], NULL);

        if (error != 0) {
            fprintf(stderr, "cannot join worker %u: %s\n", worker,
                    strerror(error));
            ++result->failures;
        }
    }
    if (timing_started && monotonic_ns(&finished) != 0) {
        ++result->failures;
        timing_started = false;
    }
    if (created != config->workers) {
        ++result->failures;
    }
    aggregate_data_result(config, workers,
                          timing_started && finished >= started
                              ? finished - started
                              : 0,
                          result);
    if (created == config->workers && result->failures == 0) {
        int verified = 0;

        if (config->scenario == SCENARIO_SEQ_WRITE) {
            for (worker = 0; worker < config->workers; ++worker) {
                char path[PATH_MAX];

                if (data_file_path(path, sizeof(path), namespace_path,
                                   worker) != 0 ||
                    (fds[worker] = open(path, O_RDONLY)) < 0) {
                    verified = -1;
                    break;
                }
            }
            if (verified == 0) {
                verified = verify_sequential_writes(config, fds);
            }
        } else if (config->scenario == SCENARIO_RAND_WRITE) {
            char path[PATH_MAX];

            if (shared_file_path(path, sizeof(path), namespace_path) != 0 ||
                (shared_fd = open(path, O_RDONLY)) < 0) {
                verified = -1;
            } else {
                verified = verify_random_writes(config, shared_fd, workers,
                                                slots_per_worker);
            }
        }

        if (verified != 0) {
            fprintf(stderr, "post-write verification failed\n");
            ++result->failures;
        }
    }

cleanup:
    if (namespace_created) {
        cleanup_data_namespace(config, namespace_path, fds, &shared_fd,
                               result);
    }
    if (workers != NULL) {
        for (worker = 0; worker < config->workers; ++worker) {
            free(workers[worker].samples);
            free(workers[worker].last_random_write);
        }
    }
    free(fds);
    free(threads);
    free(workers);
    return result->failures == 0 ? 0 : -1;
}

static uint64_t checksum_string(const char *value)
{
    return checksum_buffer((const unsigned char *)value, strlen(value), 0);
}

static int begin_operation(struct worker_context *worker, uint64_t *started)
{
    if (monotonic_ns(started) != 0) {
        ++worker->failures;
        return -1;
    }
    return 0;
}

static bool finish_operation(struct worker_context *worker, uint64_t started,
                             bool success, size_t bytes, uint64_t tag,
                             const unsigned char *buffer)
{
    static const unsigned char empty = 0;
    uint64_t finished;

    if (monotonic_ns(&finished) != 0) {
        ++worker->failures;
        return false;
    }
    if (!success) {
        ++worker->failures;
        return false;
    }
    record_success(worker, started, finished, bytes, tag,
                   bytes == 0 ? &empty : buffer);
    return true;
}

static int private_directory_path(char *path, size_t path_size,
                                  const char *namespace_path,
                                  unsigned worker)
{
    int length = snprintf(path, path_size, "%s/worker-%u", namespace_path,
                          worker);

    if (length < 0 || (size_t)length >= path_size) {
        fprintf(stderr, "microbenchmark metadata path is too long\n");
        return -1;
    }
    return 0;
}

static int private_file_path(char *path, size_t path_size,
                             const char *namespace_path, unsigned worker,
                             unsigned file)
{
    int length = snprintf(path, path_size, "%s/worker-%u/file-%u",
                          namespace_path, worker, file);

    if (length < 0 || (size_t)length >= path_size) {
        fprintf(stderr, "microbenchmark metadata file path is too long\n");
        return -1;
    }
    return 0;
}

static int shared_small_file_path(char *path, size_t path_size,
                                  const char *namespace_path,
                                  unsigned worker, unsigned file)
{
    int length = snprintf(path, path_size, "%s/file-%u-%u", namespace_path,
                          worker, file);

    if (length < 0 || (size_t)length >= path_size) {
        fprintf(stderr, "microbenchmark small-file path is too long\n");
        return -1;
    }
    return 0;
}

static void run_private_metadata_worker(struct worker_context *worker)
{
    unsigned file;

    for (file = 0; file < worker->config->files_per_worker; ++file) {
        char path[PATH_MAX];
        struct stat metadata;
        uint64_t tag;
        uint64_t started;
        int fd;

        if (private_file_path(path, sizeof(path), worker->namespace_path,
                              worker->worker_id, file) != 0) {
            ++worker->failures;
            continue;
        }
        tag = checksum_string(path);
        if (begin_operation(worker, &started) != 0) {
            continue;
        }
        fd = open(path, O_CREAT | O_EXCL | O_RDWR, 0600);
        if (!finish_operation(worker, started, fd >= 0, 0, tag, NULL)) {
            if (fd >= 0) {
                close(fd);
            }
            unlink(path);
            continue;
        }

        if (begin_operation(worker, &started) == 0) {
            int closed = close(fd);

            finish_operation(worker, started, closed == 0, 0, tag ^ 1, NULL);
            fd = -1;
        } else {
            close(fd);
            fd = -1;
        }
        if (begin_operation(worker, &started) == 0) {
            int stated = stat(path, &metadata);

            finish_operation(worker, started, stated == 0, 0,
                             tag ^ (stated == 0 ? (uint64_t)metadata.st_mode
                                                : 2),
                             NULL);
        }
        if (begin_operation(worker, &started) == 0) {
            int unlinked = unlink(path);

            finish_operation(worker, started, unlinked == 0, 0, tag ^ 3,
                             NULL);
        }
        if (fd >= 0) {
            close(fd);
        }
        if (unlink(path) != 0 && errno != ENOENT) {
            ++worker->failures;
        }
    }
}

static void run_shared_small_file_worker(struct worker_context *worker)
{
    unsigned char payload[SMALL_FILE_BYTES];
    unsigned char readback[SMALL_FILE_BYTES];
    unsigned file;

    for (file = 0; file < worker->config->files_per_worker; ++file) {
        char path[PATH_MAX];
        struct stat metadata;
        uint64_t tag;
        uint64_t started;
        int fd = -1;

        if (shared_small_file_path(path, sizeof(path), worker->namespace_path,
                                   worker->worker_id, file) != 0) {
            ++worker->failures;
            continue;
        }
        tag = checksum_string(path);
        fill_pattern(payload, sizeof(payload), worker->config->seed,
                     worker->worker_id, file, 0);

        if (begin_operation(worker, &started) != 0) {
            continue;
        }
        fd = open(path, O_CREAT | O_EXCL | O_RDWR, 0600);
        if (!finish_operation(worker, started, fd >= 0, 0, tag, NULL)) {
            if (fd >= 0) {
                close(fd);
            }
            unlink(path);
            continue;
        }

        if (begin_operation(worker, &started) == 0) {
            ssize_t written = timed_pwrite(fd, payload, sizeof(payload), 0);
            bool success = written == (ssize_t)sizeof(payload);

            if (success && worker->config->fsync_each && fsync(fd) != 0) {
                success = false;
            }
            finish_operation(worker, started, success, sizeof(payload),
                             tag ^ 1, payload);
        }
        if (begin_operation(worker, &started) == 0) {
            int closed = close(fd);

            finish_operation(worker, started, closed == 0, 0, tag ^ 2, NULL);
            fd = -1;
        } else {
            close(fd);
            fd = -1;
        }
        if (begin_operation(worker, &started) == 0) {
            fd = open(path, O_RDONLY);
            finish_operation(worker, started, fd >= 0, 0, tag ^ 3, NULL);
        }
        if (fd >= 0 && begin_operation(worker, &started) == 0) {
            ssize_t read_bytes =
                timed_pread(fd, readback, sizeof(readback), 0);
            bool read_ok = finish_operation(
                worker, started, read_bytes == (ssize_t)sizeof(readback),
                sizeof(readback), tag ^ 4, readback);

            if (read_ok && memcmp(payload, readback, sizeof(payload)) != 0) {
                ++worker->failures;
            }
        }
        if (begin_operation(worker, &started) == 0) {
            int stated = stat(path, &metadata);
            bool valid = stated == 0 && metadata.st_size == SMALL_FILE_BYTES;

            finish_operation(worker, started, valid, 0,
                             tag ^ (stated == 0 ? (uint64_t)metadata.st_mode
                                                : 5),
                             NULL);
        }
        if (fd >= 0 && begin_operation(worker, &started) == 0) {
            int closed = close(fd);

            finish_operation(worker, started, closed == 0, 0, tag ^ 6, NULL);
            fd = -1;
        } else if (fd >= 0) {
            close(fd);
            fd = -1;
        }
        if (begin_operation(worker, &started) == 0) {
            int unlinked = unlink(path);

            finish_operation(worker, started, unlinked == 0, 0, tag ^ 7,
                             NULL);
        }
        if (fd >= 0) {
            close(fd);
        }
        if (unlink(path) != 0 && errno != ENOENT) {
            ++worker->failures;
        }
    }
}

static int walk_item_path(char *path, size_t path_size,
                          const char *directory)
{
    int length = snprintf(path, path_size, "%s/item.data", directory);

    return length < 0 || (size_t)length >= path_size ? -1 : 0;
}

static int walk_child_path(char *path, size_t path_size,
                           const char *directory, unsigned child)
{
    int length = snprintf(path, path_size, "%s/dir-%u", directory, child);

    return length < 0 || (size_t)length >= path_size ? -1 : 0;
}

static int build_walk_tree(const struct config *config, const char *directory,
                           unsigned level)
{
    char item_path[PATH_MAX];
    unsigned child;
    int fd;
    unsigned char value = (unsigned char)(level ^ config->seed);

    if (walk_item_path(item_path, sizeof(item_path), directory) != 0) {
        return -1;
    }
    fd = open(item_path, O_CREAT | O_EXCL | O_WRONLY, 0600);
    if (fd < 0 || full_pwrite(fd, &value, sizeof(value), 0) != 0) {
        if (fd >= 0) {
            close(fd);
        }
        return -1;
    }
    if (close(fd) != 0) {
        return -1;
    }
    if (level == config->depth) {
        return 0;
    }
    for (child = 0; child < config->fanout; ++child) {
        char child_path[PATH_MAX];

        if (walk_child_path(child_path, sizeof(child_path), directory, child) !=
                0 ||
            mkdir(child_path, 0700) != 0 ||
            build_walk_tree(config, child_path, level + 1) != 0) {
            return -1;
        }
    }
    return 0;
}

static void walk_directory(struct worker_context *worker,
                           const char *directory)
{
    DIR *stream = opendir(directory);

    if (stream == NULL) {
        ++worker->failures;
        return;
    }
    for (;;) {
        struct dirent *entry;
        char path[PATH_MAX];
        struct stat metadata;
        uint64_t started;
        uint64_t tag;
        int stated;

        errno = 0;
        entry = readdir(stream);
        if (entry == NULL) {
            if (errno != 0) {
                ++worker->failures;
            }
            break;
        }
        if (strcmp(entry->d_name, ".") == 0 ||
            strcmp(entry->d_name, "..") == 0) {
            continue;
        }
        if (snprintf(path, sizeof(path), "%s/%s", directory,
                     entry->d_name) < 0 ||
            strlen(directory) + strlen(entry->d_name) + 2 > sizeof(path)) {
            ++worker->failures;
            continue;
        }
        if (begin_operation(worker, &started) != 0) {
            continue;
        }
        stated = lstat(path, &metadata);
        tag = checksum_string(entry->d_name);
        if (stated == 0) {
            tag ^= (uint64_t)metadata.st_mode;
            tag ^= (uint64_t)metadata.st_size << 32;
        }
        finish_operation(worker, started, stated == 0, 0, tag, NULL);
        if (stated == 0 && S_ISDIR(metadata.st_mode)) {
            walk_directory(worker, path);
        }
    }
    if (closedir(stream) != 0) {
        ++worker->failures;
    }
}

static void run_walk_worker(struct worker_context *worker)
{
    walk_directory(worker, worker->namespace_path);
    if (worker->operations != worker->expected_walk_entries) {
        ++worker->failures;
    }
}

static void *metadata_worker_main(void *argument)
{
    struct worker_context *worker = argument;
    bool interception_ready = enable_worker_interception(worker->config);

    if (!interception_ready) {
        ++worker->failures;
    }
    wait_for_start(worker);
    if (!interception_ready) {
        return NULL;
    }
    switch (worker->config->scenario) {
    case SCENARIO_MD_PRIVATE:
        run_private_metadata_worker(worker);
        break;
    case SCENARIO_SMALL_SHARED:
        run_shared_small_file_worker(worker);
        break;
    case SCENARIO_WALK:
        run_walk_worker(worker);
        break;
    default:
        ++worker->failures;
        break;
    }
    return NULL;
}

static int remove_walk_tree(const char *directory)
{
    DIR *stream = opendir(directory);
    int status = 0;

    if (stream == NULL) {
        return errno == ENOENT ? 0 : -1;
    }
    for (;;) {
        struct dirent *entry;
        char path[PATH_MAX];
        struct stat metadata;

        errno = 0;
        entry = readdir(stream);
        if (entry == NULL) {
            if (errno != 0) {
                status = -1;
            }
            break;
        }
        if (strcmp(entry->d_name, ".") == 0 ||
            strcmp(entry->d_name, "..") == 0) {
            continue;
        }
        if (snprintf(path, sizeof(path), "%s/%s", directory,
                     entry->d_name) < 0 ||
            strlen(directory) + strlen(entry->d_name) + 2 > sizeof(path) ||
            lstat(path, &metadata) != 0) {
            status = -1;
            continue;
        }
        if (S_ISDIR(metadata.st_mode)) {
            if (remove_walk_tree(path) != 0) {
                status = -1;
            }
        } else if (unlink(path) != 0) {
            status = -1;
        }
    }
    if (closedir(stream) != 0) {
        status = -1;
    }
    if (rmdir(directory) != 0) {
        status = -1;
    }
    return status;
}

static void cleanup_metadata_namespace(const struct config *config,
                                       const char *namespace_path,
                                       struct result *result)
{
    unsigned worker;

    if (config->scenario == SCENARIO_WALK) {
        if (remove_walk_tree(namespace_path) != 0) {
            ++result->failures;
        }
        return;
    }
    for (worker = 0; worker < config->workers; ++worker) {
        unsigned file;

        for (file = 0; file < config->files_per_worker; ++file) {
            char path[PATH_MAX];
            int formed = config->scenario == SCENARIO_MD_PRIVATE
                             ? private_file_path(path, sizeof(path),
                                                 namespace_path, worker, file)
                             : shared_small_file_path(
                                   path, sizeof(path), namespace_path, worker,
                                   file);

            if (formed != 0 || (unlink(path) != 0 && errno != ENOENT)) {
                ++result->failures;
            }
        }
        if (config->scenario == SCENARIO_MD_PRIVATE) {
            char path[PATH_MAX];

            if (private_directory_path(path, sizeof(path), namespace_path,
                                       worker) != 0 ||
                (rmdir(path) != 0 && errno != ENOENT)) {
                ++result->failures;
            }
        }
    }
    if (rmdir(namespace_path) != 0 && errno != ENOENT) {
        ++result->failures;
    }
}

static int prepare_metadata_namespace(const struct config *config,
                                      const char *namespace_path,
                                      uint64_t *walk_entries)
{
    unsigned worker;

    if (config->scenario == SCENARIO_MD_PRIVATE) {
        for (worker = 0; worker < config->workers; ++worker) {
            char path[PATH_MAX];

            if (private_directory_path(path, sizeof(path), namespace_path,
                                       worker) != 0 ||
                mkdir(path, 0700) != 0) {
                return -1;
            }
        }
    } else if (config->scenario == SCENARIO_WALK) {
        uint64_t total_entries;

        if (build_walk_tree(config, namespace_path, 0) != 0 ||
            !count_walk_entries(config, &total_entries) ||
            total_entries == 0) {
            return -1;
        }
        *walk_entries = total_entries - 1;
    }
    return 0;
}

static int run_metadata_scenario(const struct config *config,
                                 struct result *result)
{
    char namespace_path[PATH_MAX];
    struct worker_context *workers = NULL;
    pthread_t *threads = NULL;
    struct start_gate gate;
    uint64_t walk_entries = 0;
    uint64_t started = 0;
    uint64_t finished = 0;
    unsigned created = 0;
    unsigned worker;
    bool namespace_created = false;
    bool timing_started = false;

    if (make_data_namespace(config, namespace_path, sizeof(namespace_path)) !=
        0) {
        ++result->failures;
        return -1;
    }
    namespace_created = true;
    if (prepare_metadata_namespace(config, namespace_path, &walk_entries) !=
        0) {
        fprintf(stderr, "cannot prepare metadata namespace: %s\n",
                strerror(errno));
        ++result->failures;
        goto cleanup;
    }
    workers = calloc(config->workers, sizeof(*workers));
    threads = calloc(config->workers, sizeof(*threads));
    if (workers == NULL || threads == NULL) {
        fprintf(stderr, "cannot allocate metadata worker state\n");
        ++result->failures;
        goto cleanup;
    }
    atomic_init(&gate.ready, 0);
    atomic_init(&gate.start, false);
    for (worker = 0; worker < config->workers; ++worker) {
        size_t sample_capacity =
            config->scenario == SCENARIO_MD_PRIVATE
                ? (size_t)config->files_per_worker * 4
                : config->scenario == SCENARIO_SMALL_SHARED
                      ? (size_t)config->files_per_worker * 8
                      : (size_t)walk_entries;

        workers[worker] = (struct worker_context){
            .config = config,
            .gate = &gate,
            .namespace_path = namespace_path,
            .worker_id = worker,
            .expected_walk_entries = walk_entries,
            .sample_capacity = sample_capacity,
        };
        workers[worker].samples =
            calloc(sample_capacity, sizeof(*workers[worker].samples));
        if (workers[worker].samples == NULL) {
            fprintf(stderr, "cannot allocate metadata latency state\n");
            ++result->failures;
            goto cleanup;
        }
    }
    for (worker = 0; worker < config->workers; ++worker) {
        int error = pthread_create(&threads[worker], NULL,
                                   metadata_worker_main, &workers[worker]);

        if (error != 0) {
            fprintf(stderr, "cannot create metadata worker %u: %s\n", worker,
                    strerror(error));
            ++result->failures;
            break;
        }
        ++created;
    }
    while (atomic_load_explicit(&gate.ready, memory_order_acquire) < created) {
        sched_yield();
    }
    if (monotonic_ns(&started) == 0) {
        timing_started = true;
    } else {
        ++result->failures;
    }
    atomic_store_explicit(&gate.start, true, memory_order_release);
    for (worker = 0; worker < created; ++worker) {
        int error = pthread_join(threads[worker], NULL);

        if (error != 0) {
            fprintf(stderr, "cannot join metadata worker %u: %s\n", worker,
                    strerror(error));
            ++result->failures;
        }
    }
    if (timing_started && monotonic_ns(&finished) != 0) {
        ++result->failures;
        timing_started = false;
    }
    if (created != config->workers) {
        ++result->failures;
    }
    aggregate_data_result(config, workers,
                          timing_started && finished >= started
                              ? finished - started
                              : 0,
                          result);

cleanup:
    if (namespace_created) {
        cleanup_metadata_namespace(config, namespace_path, result);
    }
    if (workers != NULL) {
        for (worker = 0; worker < config->workers; ++worker) {
            free(workers[worker].samples);
        }
    }
    free(threads);
    free(workers);
    return result->failures == 0 ? 0 : -1;
}

static double finite_or_zero(double value)
{
    return isfinite(value) ? value : 0.0;
}

int emit_result(const struct result *result)
{
    int written = printf(
        "{\"schema\":1,\"scenario\":\"%s\",\"workers\":%u,"
        "\"operations\":%" PRIu64 ",\"bytes\":%" PRIu64 ","
        "\"elapsed_seconds\":%.9f,\"throughput_mib_s\":%.9f,"
        "\"iops\":%.9f,\"latency_avg_us\":%.9f,"
        "\"latency_p50_us\":%.9f,\"latency_p95_us\":%.9f,"
        "\"latency_p99_us\":%.9f,\"failures\":%" PRIu64 ","
        "\"checksum\":%" PRIu64 "}\n",
        result->scenario, result->workers, result->operations, result->bytes,
        finite_or_zero(result->elapsed_seconds),
        finite_or_zero(result->throughput_mib_s),
        finite_or_zero(result->iops),
        finite_or_zero(result->latency_avg_us),
        finite_or_zero(result->latency_p50_us),
        finite_or_zero(result->latency_p95_us),
        finite_or_zero(result->latency_p99_us), result->failures,
        result->checksum);

    return written < 0 || fflush(stdout) != 0 ? -1 : 0;
}

int main(int argc, char **argv)
{
    struct config config;
    struct result result = {0};
    int parsed = parse_config(argc, argv, &config);
    int status;

    if (parsed > 0) {
        return 0;
    }
    if (parsed < 0) {
        return 2;
    }
    if (config.require_thread_intercept) {
        resolve_worker_interception_api();
    }
    if (config.require_thread_intercept &&
        !worker_interception_api_available()) {
        fprintf(stderr, "worker interception API is unavailable\n");
        return 2;
    }

    result.scenario = scenario_name(config.scenario);
    result.workers = config.workers;
    if (config.scenario == SCENARIO_SEQ_WRITE ||
        config.scenario == SCENARIO_SEQ_READ ||
        config.scenario == SCENARIO_RAND_WRITE ||
        config.scenario == SCENARIO_RAND_READ) {
        status = run_data_scenario(&config, &result);
        if (emit_result(&result) != 0) {
            return 2;
        }
        return status == 0 ? 0 : 1;
    }
    status = run_metadata_scenario(&config, &result);
    if (emit_result(&result) != 0) {
        return 2;
    }
    return status == 0 ? 0 : 1;
}
