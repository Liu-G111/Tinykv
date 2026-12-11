#include "test_util.hpp"
#include "platform.hpp"
#include "core/ReplicationManager.hpp"
#include <atomic>
#include <chrono>
#include <thread>

int main() {
    tk_socket_init();
    int listener = static_cast<int>(socket(AF_INET, SOCK_STREAM, 0));
    CHECK(listener != static_cast<int>(TK_INVALID_SOCKET));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    CHECK(bind(listener, (sockaddr *)&addr, sizeof(addr)) == 0);
    CHECK(listen(listener, 1) == 0);
#ifdef _WIN32
    int addr_len = sizeof(addr);
#else
    socklen_t addr_len = sizeof(addr);
#endif
    CHECK(getsockname(listener, (sockaddr *)&addr, &addr_len) == 0);

    std::atomic<size_t> received{0};
    std::thread server([&] {
        int client = static_cast<int>(accept(listener, nullptr, nullptr));
        CHECK(client != static_cast<int>(TK_INVALID_SOCKET));
        char buf[4096];
        while (true) {
            int n = recv(client, buf, sizeof(buf), 0);
            if (n <= 0) break;
            received.fetch_add(static_cast<size_t>(n));
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        tk_close_fd(client);
    });

    int out = static_cast<int>(socket(AF_INET, SOCK_STREAM, 0));
    CHECK(out != static_cast<int>(TK_INVALID_SOCKET));
    CHECK(connect(out, (sockaddr *)&addr, sizeof(addr)) == 0);
    CHECK(tk_set_nonblocking(out) == 0);   // 强制 send_all_fd 处理 EWOULDBLOCK
    std::string payload(1024 * 1024, 'x');
    CHECK(core::send_all_fd(out, payload));
    tk_close_fd(out);
    server.join();
    tk_close_fd(listener);
    CHECK(received.load() == payload.size());
    tk_socket_cleanup();
    std::cout << "sendall OK" << std::endl;
    return 0;
}
