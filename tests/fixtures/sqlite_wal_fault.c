#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* Limit injected faults to the WAL file in the disposable test directory. */
static int intercept_sync(int fd, const char *symbol) {
    int (*real_sync)(int) = dlsym(RTLD_NEXT, symbol);
    if (!real_sync) {
        errno = ENOSYS;
        return -1;
    }
    const char *wal = getenv("ATTACUS_FAULT_WAL");
    const char *marker = getenv("ATTACUS_FAULT_MARKER");
    const char *mode = getenv("ATTACUS_FAULT_MODE");
    if (wal && marker && mode && access(marker, F_OK) == 0) {
        char link[64], path[PATH_MAX];
        snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
        ssize_t length = readlink(link, path, sizeof(path) - 1);
        if (length >= 0) {
            path[length] = '\0';
            if (strcmp(path, wal) == 0) {
                dprintf(STDERR_FILENO, "Intercepted SQLite WAL %s (%s)\n", symbol, mode);
                if (strcmp(mode, "eio") == 0) {
                    errno = EIO;
                    return -1;
                }
                while (strcmp(mode, "stall") == 0 && access(marker, F_OK) == 0) {
                    usleep(10000);
                }
            }
        }
    }
    return real_sync(fd);
}

/* Cover the WAL sync calls selected by SQLite's Unix VFS. */
int fdatasync(int fd) {
    return intercept_sync(fd, "fdatasync");
}

/* Also cover builds that use fsync for WAL commits. */
int fsync(int fd) {
    return intercept_sync(fd, "fsync");
}
