/* Blocking C API for the S3 Append Filesystem. Link with -ls3afs.
 *
 * Connect to the Unix socket of a running `s3afs serve --socket PATH`. Paths
 * are absolute within the volume. Every function is thread-safe. Functions
 * return a nonnegative result, or a negated Linux errno such as -ENOENT.
 */
#ifndef S3AFS_H
#define S3AFS_H

#include <stddef.h>
#include <stdint.h>
#include <sys/stat.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct s3afs_client s3afs_client;

typedef struct s3afs_write_result {
    uint64_t start; /* file offset chosen for the first byte */
    uint64_t count;
} s3afs_write_result;

typedef struct s3afs_entry {
    uint64_t ino;
    uint8_t type; /* DT_REG, DT_DIR or DT_LNK */
    char name[256];
} s3afs_entry;

int s3afs_connect(const char *socket, s3afs_client **out);
void s3afs_disconnect(s3afs_client *client);

/* `flags` and `mode` follow open(2). The umask is not applied. Returns a handle
 * through `out`, which s3afs_close releases. */
int s3afs_open(s3afs_client *client, const char *path, int flags, uint32_t mode,
               uint64_t *out);
int s3afs_close(s3afs_client *client, uint64_t handle);

int64_t s3afs_pread(s3afs_client *client, uint64_t handle, void *buffer,
                    size_t length, uint64_t offset);
int64_t s3afs_pwrite(s3afs_client *client, uint64_t handle, const void *buffer,
                     size_t length, uint64_t offset);
/* Write at end of file and report the offset assigned. Up to 8 MiB commits as
 * one unit. A retry with the same nonnull `key` and bytes returns the original
 * result. Keys are remembered for at least one hour. */
int s3afs_append(s3afs_client *client, uint64_t handle, const void *buffer,
                 size_t length, const char *key, s3afs_write_result *out);
int s3afs_fsync(s3afs_client *client, uint64_t handle);
int s3afs_fstat(s3afs_client *client, uint64_t handle, struct stat *out);
int s3afs_ftruncate(s3afs_client *client, uint64_t handle, uint64_t size);

int s3afs_stat(s3afs_client *client, const char *path, struct stat *out);
int s3afs_lstat(s3afs_client *client, const char *path, struct stat *out);
int s3afs_mkdir(s3afs_client *client, const char *path, uint32_t mode);
int s3afs_unlink(s3afs_client *client, const char *path);
int s3afs_rmdir(s3afs_client *client, const char *path);
int s3afs_rename(s3afs_client *client, const char *from, const char *to);
int s3afs_link(s3afs_client *client, const char *from, const char *to);
int s3afs_symlink(s3afs_client *client, const char *target, const char *path);
/* Store up to `length` target bytes without a terminator and return the count. */
int64_t s3afs_readlink(s3afs_client *client, const char *path, char *buffer,
                       size_t length);
/* Fill up to `capacity` entries starting at `position` of an open directory.
 * Returns the number stored, or zero at the end. Position zero takes a new
 * snapshot. Includes "." and "..". */
int64_t s3afs_readdir(s3afs_client *client, uint64_t handle, uint64_t position,
                      s3afs_entry *entries, size_t capacity);

#ifdef __cplusplus
}
#endif
#endif
