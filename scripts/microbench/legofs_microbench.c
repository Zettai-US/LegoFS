#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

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
        if (!checked_mul_u64(config->workers, config->files_per_worker,
                             &file_count) ||
            !checked_mul_u64(file_count, 4, &sample_count)) {
            file_count = UINT64_MAX;
            sample_count = UINT64_MAX;
        }
        break;
    case SCENARIO_SMALL_SHARED:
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

static double finite_or_zero(double value)
{
    return isfinite(value) ? value : 0.0;
}

int emit_result(const struct result *result)
{
    return printf(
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
        result->checksum) < 0
               ? -1
               : 0;
}

int main(int argc, char **argv)
{
    struct config config;
    int parsed = parse_config(argc, argv, &config);

    if (parsed > 0) {
        return 0;
    }
    if (parsed < 0) {
        return 2;
    }

    fprintf(stderr, "scenario not implemented: %s\n",
            scenario_name(config.scenario));
    return 2;
}
