// Linked only into the Linux control executable. Count successful writes
// on the selected TCP port. Never inspect payloads or change the call.
#include <errno.h>
#include <netinet/in.h>
#include <stdatomic.h>
#include <stdint.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

static _Atomic uint16_t port;
static _Atomic uint64_t calls, bytes, small;

void select_port(uint16_t value) {
    atomic_store(&port, htons(value));
}

void write_counts(uint64_t out[3]) {
    out[0] = atomic_load(&calls);
    out[1] = atomic_load(&bytes);
    out[2] = atomic_load(&small);
}

static ssize_t record(int fd, ssize_t n) {
    uint16_t target = atomic_load_explicit(&port, memory_order_relaxed);
    if (!target || n <= 0) return n;
    int saved = errno;
    union {
        struct sockaddr addr;
        struct sockaddr_in v4;
        struct sockaddr_in6 v6;
    } socket;
    socklen_t len = sizeof(socket);
    if (!getpeername(fd, &socket.addr, &len) &&
        (socket.addr.sa_family == AF_INET || socket.addr.sa_family == AF_INET6)) {
        // Both IP address families place the port at the same offset.
        if (socket.v4.sin_port == target ||
            (!getsockname(fd, &socket.addr, &len) && socket.v4.sin_port == target)) {
            atomic_fetch_add_explicit(&calls, 1, memory_order_relaxed);
            atomic_fetch_add_explicit(&bytes, n, memory_order_relaxed);
            if (n < 1024) atomic_fetch_add_explicit(&small, 1, memory_order_relaxed);
        }
    }
    errno = saved;
    return n;
}

#define WRAP(name, args, call) \
    extern ssize_t __real_##name args; \
    ssize_t __wrap_##name args { return record(fd, __real_##name call); }

WRAP(write, (int fd, const void *p, size_t n), (fd, p, n))
WRAP(writev, (int fd, const struct iovec *v, int n), (fd, v, n))
WRAP(send, (int fd, const void *p, size_t n, int flags), (fd, p, n, flags))
WRAP(sendmsg, (int fd, const struct msghdr *m, int flags), (fd, m, flags))
WRAP(sendto, (int fd, const void *p, size_t n, int flags, const struct sockaddr *a, socklen_t len),
     (fd, p, n, flags, a, len))
