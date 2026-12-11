#pragma once

// socket 句柄转换：POSIX 上 fd 就是 int，Windows 上是 SOCKET
#ifdef _WIN32
    #define TK_SOCK(fd) static_cast<SOCKET>(fd)
#else
    #define TK_SOCK(fd) (fd)
#endif

#ifdef _WIN32
    #ifndef WIN32_LEAN_AND_MEAN
    #define WIN32_LEAN_AND_MEAN
    #endif
    #define FD_SETSIZE 4096
    #include <winsock2.h>
    #include <ws2tcpip.h>
    #include <windows.h>
    #include <io.h>
    #include <Basetsd.h>

    #pragma comment(lib, "ws2_32.lib")

    #undef DELETE
    #undef ERROR
    #undef near
    #undef far
    #undef min
    #undef max

    typedef SSIZE_T ssize_t;

    #define TK_CLOSE_SOCKET closesocket
    #define TK_INVALID_SOCKET INVALID_SOCKET
    #define TK_SOCKET_ERROR SOCKET_ERROR
    #define TK_ERR WSAGetLastError()
    #define TK_WOULDBLOCK WSAEWOULDBLOCK
    #define TK_TIMEOUT WSAETIMEDOUT
    #define TK_SHUT_RDWR SD_BOTH

    inline int tk_set_nonblocking(SOCKET fd) {
        unsigned long mode = 1;
        return ioctlsocket(fd, FIONBIO, &mode);
    }

    // 等待 socket 可写：返回 1 可写、0 超时、-1 错误
    inline int tk_wait_writable(int fd, int timeout_ms) {
        WSAPOLLFD pfd{};
        pfd.fd = static_cast<SOCKET>(fd);
        pfd.events = POLLWRNORM;
        int rc = WSAPoll(&pfd, 1, timeout_ms);
        if (rc > 0) return 1;
        if (rc == 0) return 0;
        return -1;
    }

    // 设置接收超时（毫秒），0 表示不超时
    inline int tk_set_recv_timeout(int fd, int timeout_ms) {
        DWORD t = static_cast<DWORD>(timeout_ms);
        return setsockopt(static_cast<SOCKET>(fd), SOL_SOCKET, SO_RCVTIMEO,
                          reinterpret_cast<const char*>(&t), sizeof(t));
    }

    inline void tk_shutdown(int fd) {
        shutdown(static_cast<SOCKET>(fd), SD_BOTH);
    }

    inline void tk_close_fd(int fd) {
        closesocket(static_cast<SOCKET>(fd));
    }

    inline bool tk_socket_init() {
        WSADATA wsa;
        return WSAStartup(MAKEWORD(2, 2), &wsa) == 0;
    }

    inline void tk_socket_cleanup() {
        WSACleanup();
    }

#else
    #include <sys/socket.h>
    #include <netinet/in.h>
    #include <netinet/tcp.h>
    #include <arpa/inet.h>
    #include <unistd.h>
    #include <fcntl.h>
    #include <errno.h>
    #include <sys/types.h>
    #include <sys/time.h>
    #include <poll.h>
    #include <signal.h>

    // 让平台无关代码里的 static_cast<SOCKET>(fd) 在 POSIX 上也能编过
    typedef int SOCKET;

    #define TK_CLOSE_SOCKET close
    #define TK_INVALID_SOCKET (-1)
    #define TK_SOCKET_ERROR (-1)
    #define TK_ERR errno
    #define TK_WOULDBLOCK EWOULDBLOCK
    #define TK_TIMEOUT EWOULDBLOCK
    #define TK_SHUT_RDWR SHUT_RDWR

    inline int tk_set_nonblocking(int fd) {
        int flags = fcntl(fd, F_GETFL, 0);
        return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }

    // 等待 socket 可写：返回 1 可写、0 超时、-1 错误
    inline int tk_wait_writable(int fd, int timeout_ms) {
        pollfd pfd{};
        pfd.fd = fd;
        pfd.events = POLLOUT;
        int rc = poll(&pfd, 1, timeout_ms);
        if (rc > 0) return 1;
        if (rc == 0) return 0;
        return -1;
    }

    // 设置接收超时（毫秒），0 表示不超时
    inline int tk_set_recv_timeout(int fd, int timeout_ms) {
        timeval tv{};
        tv.tv_sec = timeout_ms / 1000;
        tv.tv_usec = (timeout_ms % 1000) * 1000;
        return setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    }

    inline void tk_shutdown(int fd) {
        shutdown(fd, SHUT_RDWR);
    }

    inline void tk_close_fd(int fd) {
        close(fd);
    }

    inline bool tk_socket_init() {
        signal(SIGPIPE, SIG_IGN);
        return true;
    }

    inline void tk_socket_cleanup() {}
#endif
