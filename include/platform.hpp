#pragma once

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

    inline int tk_set_nonblocking(SOCKET fd) {
        unsigned long mode = 1;
        return ioctlsocket(fd, FIONBIO, &mode);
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
    #include <signal.h>

    #define TK_CLOSE_SOCKET close
    #define TK_INVALID_SOCKET (-1)
    #define TK_SOCKET_ERROR (-1)
    #define TK_ERR errno
    #define TK_WOULDBLOCK EWOULDBLOCK

    inline int tk_set_nonblocking(int fd) {
        int flags = fcntl(fd, F_GETFL, 0);
        return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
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
