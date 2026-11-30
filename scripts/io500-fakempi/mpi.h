#ifndef LEGOFS_FAKE_MPI_H
#define LEGOFS_FAKE_MPI_H

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>

typedef int MPI_Comm;
typedef int MPI_Group;
typedef int MPI_Datatype;
typedef int MPI_Op;
typedef int MPI_Info;
typedef int MPI_File;
typedef long MPI_Aint;
typedef long long MPI_Offset;
typedef long long MPI_Count;

typedef struct {
    int MPI_SOURCE;
    int MPI_TAG;
    int MPI_ERROR;
    int count;
} MPI_Status;

#define MPI_SUCCESS 0
#define MPI_COMM_WORLD 0
#define MPI_COMM_SELF 1
#define MPI_COMM_NULL (-1)
#define MPI_GROUP_NULL (-1)
#define MPI_INFO_NULL 0
#define MPI_FILE_NULL 0
#define MPI_STATUS_IGNORE ((MPI_Status *)0)
#define MPI_STATUSES_IGNORE ((MPI_Status *)0)
#define MPI_IN_PLACE ((void *)1)
#define MPI_ANY_SOURCE (-2)
#define MPI_ANY_TAG (-1)
#define MPI_MAX_ERROR_STRING 256
#define MPI_MAX_PROCESSOR_NAME 256
#define MPI_MAX_INFO_VAL 1024
#define MPI_BSEND_OVERHEAD 0
#define MPI_ERRORS_RETURN 0
#define MPI_COMM_TYPE_SHARED 0

#define MPI_CHAR 1
#define MPI_BYTE 2
#define MPI_INT 3
#define MPI_UNSIGNED 4
#define MPI_LONG 5
#define MPI_LONG_LONG 6
#define MPI_LONG_LONG_INT 7
#define MPI_FLOAT 8
#define MPI_DOUBLE 9
#define MPI_UINT64_T 10
#define MPI_INT64_T 11

#define MPI_SUM 1
#define MPI_MIN 2
#define MPI_MAX 3

#define MPI_MODE_RDONLY 0x1
#define MPI_MODE_RDWR 0x2
#define MPI_MODE_WRONLY 0x4
#define MPI_MODE_CREATE 0x8
#define MPI_MODE_EXCL 0x10
#define MPI_MODE_APPEND 0x20
#define MPI_MODE_UNIQUE_OPEN 0x40
#define MPI_ORDER_C 0
#define MPI_SEEK_SET SEEK_SET

#define MPI_VERSION 3
#define MPI_SUBVERSION 1

#ifndef MPIAPI
#define MPIAPI
#endif

static inline int MPI_Init(int *argc, char ***argv) {
    (void)argc;
    (void)argv;
    return MPI_SUCCESS;
}
static inline int MPI_Finalize(void) { return MPI_SUCCESS; }
static inline int MPI_Initialized(int *flag) {
    *flag = 1;
    return MPI_SUCCESS;
}
static inline int MPI_Abort(MPI_Comm comm, int errorcode) {
    (void)comm;
    exit(errorcode);
    return MPI_SUCCESS;
}
static inline int MPI_Comm_rank(MPI_Comm comm, int *rank) {
    (void)comm;
    *rank = 0;
    return MPI_SUCCESS;
}
static inline int MPI_Comm_size(MPI_Comm comm, int *size) {
    (void)comm;
    *size = 1;
    return MPI_SUCCESS;
}
static inline int MPI_Comm_split(MPI_Comm comm, int color, int key, MPI_Comm *newcomm) {
    (void)key;
    *newcomm = color < 0 ? MPI_COMM_NULL : comm;
    return MPI_SUCCESS;
}
static inline int MPI_Comm_split_type(
    MPI_Comm comm,
    int split_type,
    int key,
    MPI_Info info,
    MPI_Comm *newcomm
) {
    (void)split_type;
    (void)key;
    (void)info;
    *newcomm = comm;
    return MPI_SUCCESS;
}
static inline int MPI_Comm_free(MPI_Comm *comm) {
    *comm = MPI_COMM_NULL;
    return MPI_SUCCESS;
}
static inline int MPI_Comm_group(MPI_Comm comm, MPI_Group *group) {
    (void)comm;
    *group = 0;
    return MPI_SUCCESS;
}
static inline int MPI_Comm_create(MPI_Comm comm, MPI_Group group, MPI_Comm *newcomm) {
    (void)group;
    *newcomm = comm;
    return MPI_SUCCESS;
}
static inline int MPI_Group_range_incl(
    MPI_Group group,
    int n,
    int ranges[][3],
    MPI_Group *newgroup
) {
    (void)group;
    (void)n;
    (void)ranges;
    *newgroup = 0;
    return MPI_SUCCESS;
}
static inline int MPI_Group_free(MPI_Group *group) {
    *group = MPI_GROUP_NULL;
    return MPI_SUCCESS;
}
static inline int MPI_Group_Free(MPI_Group *group) { return MPI_Group_free(group); }
static inline int MPI_Barrier(MPI_Comm comm) {
    (void)comm;
    return MPI_SUCCESS;
}
static inline int MPI_Bcast(void *buffer, int count, MPI_Datatype datatype, int root, MPI_Comm comm) {
    (void)buffer;
    (void)count;
    (void)datatype;
    (void)root;
    (void)comm;
    return MPI_SUCCESS;
}
static inline int MPI_Buffer_attach(void *buffer, int size) {
    (void)buffer;
    (void)size;
    return MPI_SUCCESS;
}
static inline int MPI_Buffer_detach(void *buffer, int *size) {
    (void)buffer;
    if (size) *size = 0;
    return MPI_SUCCESS;
}
static inline int MPI_Send(
    const void *buf,
    int count,
    MPI_Datatype datatype,
    int dest,
    int tag,
    MPI_Comm comm
) {
    (void)buf;
    (void)count;
    (void)datatype;
    (void)dest;
    (void)tag;
    (void)comm;
    return MPI_SUCCESS;
}
static inline int MPI_Bsend(
    const void *buf,
    int count,
    MPI_Datatype datatype,
    int dest,
    int tag,
    MPI_Comm comm
) {
    return MPI_Send(buf, count, datatype, dest, tag, comm);
}
static inline int MPI_Recv(
    void *buf,
    int count,
    MPI_Datatype datatype,
    int source,
    int tag,
    MPI_Comm comm,
    MPI_Status *status
) {
    (void)buf;
    (void)count;
    (void)datatype;
    (void)source;
    (void)tag;
    (void)comm;
    if (status) {
        status->MPI_SOURCE = source;
        status->MPI_TAG = tag;
        status->count = 0;
    }
    return MPI_SUCCESS;
}
static inline int MPI_Iprobe(
    int source,
    int tag,
    MPI_Comm comm,
    int *flag,
    MPI_Status *status
) {
    (void)source;
    (void)tag;
    (void)comm;
    if (flag) *flag = 0;
    if (status) status->count = 0;
    return MPI_SUCCESS;
}

static inline size_t legofs_fake_mpi_type_size(MPI_Datatype datatype) {
    switch (datatype) {
    case MPI_CHAR:
    case MPI_BYTE:
        return 1;
    case MPI_INT:
    case MPI_UNSIGNED:
        return sizeof(int);
    case MPI_LONG:
        return sizeof(long);
    case MPI_LONG_LONG:
    case MPI_LONG_LONG_INT:
    case MPI_INT64_T:
    case MPI_UINT64_T:
        return 8;
    case MPI_FLOAT:
        return sizeof(float);
    case MPI_DOUBLE:
        return sizeof(double);
    default:
        return 1;
    }
}

static inline int legofs_fake_mpi_copy(
    void *recvbuf,
    const void *sendbuf,
    int count,
    MPI_Datatype datatype
) {
    if (
        !recvbuf || !sendbuf || sendbuf == recvbuf || sendbuf == MPI_IN_PLACE ||
        recvbuf == MPI_IN_PLACE
    ) {
        return MPI_SUCCESS;
    }
    memcpy(recvbuf, sendbuf, (size_t)count * legofs_fake_mpi_type_size(datatype));
    return MPI_SUCCESS;
}

static inline int MPI_Reduce(
    const void *sendbuf,
    void *recvbuf,
    int count,
    MPI_Datatype datatype,
    MPI_Op op,
    int root,
    MPI_Comm comm
) {
    (void)op;
    (void)root;
    (void)comm;
    return legofs_fake_mpi_copy(recvbuf, sendbuf, count, datatype);
}
static inline int MPI_Allreduce(
    const void *sendbuf,
    void *recvbuf,
    int count,
    MPI_Datatype datatype,
    MPI_Op op,
    MPI_Comm comm
) {
    (void)op;
    (void)comm;
    return legofs_fake_mpi_copy(recvbuf, sendbuf, count, datatype);
}
static inline int MPI_Gather(
    const void *sendbuf,
    int sendcount,
    MPI_Datatype sendtype,
    void *recvbuf,
    int recvcount,
    MPI_Datatype recvtype,
    int root,
    MPI_Comm comm
) {
    (void)recvcount;
    (void)recvtype;
    (void)root;
    (void)comm;
    return legofs_fake_mpi_copy(recvbuf, sendbuf, sendcount, sendtype);
}
static inline int MPI_Get_count(const MPI_Status *status, MPI_Datatype datatype, int *count) {
    (void)datatype;
    *count = status ? status->count : 0;
    return MPI_SUCCESS;
}
static inline int MPI_Get_elements_x(
    const MPI_Status *status,
    MPI_Datatype datatype,
    MPI_Count *count
) {
    (void)datatype;
    *count = status ? status->count : 0;
    return MPI_SUCCESS;
}
static inline int MPI_Error_string(int errorcode, char *string, int *resultlen) {
    int n = snprintf(string, MPI_MAX_ERROR_STRING, "fake MPI error %d", errorcode);
    if (resultlen) *resultlen = n;
    return MPI_SUCCESS;
}
static inline int MPI_Get_processor_name(char *name, int *resultlen) {
    const char *n = "legofs-fake-mpi";
    strcpy(name, n);
    if (resultlen) *resultlen = (int)strlen(n);
    return MPI_SUCCESS;
}
static inline int MPI_Get_version(int *version, int *subversion) {
    *version = MPI_VERSION;
    *subversion = MPI_SUBVERSION;
    return MPI_SUCCESS;
}
static inline double MPI_Wtime(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (double)tv.tv_sec + (double)tv.tv_usec / 1000000.0;
}

static inline int MPI_Info_create(MPI_Info *info) {
    *info = 1;
    return MPI_SUCCESS;
}
static inline int MPI_Info_free(MPI_Info *info) {
    *info = MPI_INFO_NULL;
    return MPI_SUCCESS;
}
static inline int MPI_Info_set(MPI_Info info, const char *key, const char *value) {
    (void)info;
    (void)key;
    (void)value;
    return MPI_SUCCESS;
}
static inline int MPI_Info_get(
    MPI_Info info,
    const char *key,
    int valuelen,
    char *value,
    int *flag
) {
    (void)info;
    (void)key;
    (void)valuelen;
    if (value) *value = '\0';
    if (flag) *flag = 0;
    return MPI_SUCCESS;
}
static inline int MPI_Info_get_nkeys(MPI_Info info, int *nkeys) {
    (void)info;
    *nkeys = 0;
    return MPI_SUCCESS;
}
static inline int MPI_Info_get_nthkey(MPI_Info info, int n, char *key) {
    (void)info;
    (void)n;
    if (key) *key = '\0';
    return MPI_SUCCESS;
}
static inline int MPI_Errhandler_set(MPI_Comm comm, int errhandler) {
    (void)comm;
    (void)errhandler;
    return MPI_SUCCESS;
}

static inline int MPI_Type_contiguous(int count, MPI_Datatype oldtype, MPI_Datatype *newtype) {
    (void)count;
    *newtype = oldtype;
    return MPI_SUCCESS;
}
static inline int MPI_Type_create_resized(
    MPI_Datatype oldtype,
    MPI_Aint lb,
    MPI_Aint extent,
    MPI_Datatype *newtype
) {
    (void)lb;
    (void)extent;
    *newtype = oldtype;
    return MPI_SUCCESS;
}
static inline int MPI_Type_create_hvector(
    int count,
    int blocklength,
    MPI_Aint stride,
    MPI_Datatype oldtype,
    MPI_Datatype *newtype
) {
    (void)count;
    (void)blocklength;
    (void)stride;
    *newtype = oldtype;
    return MPI_SUCCESS;
}
static inline int MPI_Type_create_subarray(
    int ndims,
    const int sizes[],
    const int subsizes[],
    const int starts[],
    int order,
    MPI_Datatype oldtype,
    MPI_Datatype *newtype
) {
    (void)ndims;
    (void)sizes;
    (void)subsizes;
    (void)starts;
    (void)order;
    *newtype = oldtype;
    return MPI_SUCCESS;
}
static inline int MPI_Type_commit(MPI_Datatype *datatype) {
    (void)datatype;
    return MPI_SUCCESS;
}
static inline int MPI_Type_free(MPI_Datatype *datatype) {
    *datatype = 0;
    return MPI_SUCCESS;
}
static inline int MPI_Type_size_x(MPI_Datatype datatype, MPI_Count *size) {
    *size = (MPI_Count)legofs_fake_mpi_type_size(datatype);
    return MPI_SUCCESS;
}

static inline int MPI_File_open(
    MPI_Comm comm,
    const char *filename,
    int amode,
    MPI_Info info,
    MPI_File *fh
) {
    (void)comm;
    (void)filename;
    (void)amode;
    (void)info;
    *fh = -1;
    return 1;
}
static inline int MPI_File_close(MPI_File *fh) {
    *fh = MPI_FILE_NULL;
    return MPI_SUCCESS;
}
static inline int MPI_File_delete(const char *filename, MPI_Info info) {
    (void)filename;
    (void)info;
    return MPI_SUCCESS;
}
static inline int MPI_File_get_info(MPI_File fh, MPI_Info *info) {
    (void)fh;
    *info = MPI_INFO_NULL;
    return MPI_SUCCESS;
}
static inline int MPI_File_get_size(MPI_File fh, MPI_Offset *size) {
    (void)fh;
    *size = 0;
    return MPI_SUCCESS;
}
static inline int MPI_File_preallocate(MPI_File fh, MPI_Offset size) {
    (void)fh;
    (void)size;
    return MPI_SUCCESS;
}
static inline int MPI_File_read(
    MPI_File fh,
    void *buf,
    int count,
    MPI_Datatype datatype,
    MPI_Status *status
) {
    (void)fh;
    (void)buf;
    (void)count;
    (void)datatype;
    if (status) status->count = 0;
    return MPI_SUCCESS;
}
static inline int MPI_File_read_at(
    MPI_File fh,
    MPI_Offset offset,
    void *buf,
    int count,
    MPI_Datatype datatype,
    MPI_Status *status
) {
    (void)offset;
    return MPI_File_read(fh, buf, count, datatype, status);
}
static inline int MPI_File_read_all(
    MPI_File fh,
    void *buf,
    int count,
    MPI_Datatype datatype,
    MPI_Status *status
) {
    return MPI_File_read(fh, buf, count, datatype, status);
}
static inline int MPI_File_read_at_all(
    MPI_File fh,
    MPI_Offset offset,
    void *buf,
    int count,
    MPI_Datatype datatype,
    MPI_Status *status
) {
    return MPI_File_read_at(fh, offset, buf, count, datatype, status);
}
static inline int MPI_File_write(
    MPI_File fh,
    const void *buf,
    int count,
    MPI_Datatype datatype,
    MPI_Status *status
) {
    (void)fh;
    (void)buf;
    (void)count;
    (void)datatype;
    if (status) status->count = count;
    return MPI_SUCCESS;
}
static inline int MPI_File_write_at(
    MPI_File fh,
    MPI_Offset offset,
    const void *buf,
    int count,
    MPI_Datatype datatype,
    MPI_Status *status
) {
    (void)offset;
    return MPI_File_write(fh, buf, count, datatype, status);
}
static inline int MPI_File_write_all(
    MPI_File fh,
    const void *buf,
    int count,
    MPI_Datatype datatype,
    MPI_Status *status
) {
    return MPI_File_write(fh, buf, count, datatype, status);
}
static inline int MPI_File_write_at_all(
    MPI_File fh,
    MPI_Offset offset,
    const void *buf,
    int count,
    MPI_Datatype datatype,
    MPI_Status *status
) {
    return MPI_File_write_at(fh, offset, buf, count, datatype, status);
}
static inline int MPI_File_seek(MPI_File fh, MPI_Offset offset, int whence) {
    (void)fh;
    (void)offset;
    (void)whence;
    return MPI_SUCCESS;
}
static inline int MPI_File_set_size(MPI_File fh, MPI_Offset size) {
    (void)fh;
    (void)size;
    return MPI_SUCCESS;
}
static inline int MPI_File_set_view(
    MPI_File fh,
    MPI_Offset disp,
    MPI_Datatype etype,
    MPI_Datatype filetype,
    const char *datarep,
    MPI_Info info
) {
    (void)fh;
    (void)disp;
    (void)etype;
    (void)filetype;
    (void)datarep;
    (void)info;
    return MPI_SUCCESS;
}
static inline int MPI_File_sync(MPI_File fh) {
    (void)fh;
    return MPI_SUCCESS;
}

#endif
