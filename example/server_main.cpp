#include <iostream>
#include <thread>
#include <chrono>
#include <string>
#include <memory>
#include <csignal>
#include "platform.hpp"
#include "server/server.hpp"

std::unique_ptr<Tinykv_Server> server;

std::atomic<bool> g_shutdown(false);

void SignalHandler(int sig)
{
    if (sig == SIGINT || sig == SIGTERM)
    {
        std::cout << "\nShutting down server..." << std::endl;
        g_shutdown = true;
    }
}

int main(int argc, char* argv[]) {
    try {
        tk_socket_init();

        std::string config_path = "../lsmConfig.conf";
        if (argc > 1) {
            config_path = argv[1];
        }

        server = std::make_unique<Tinykv_Server>(config_path.c_str());

        if (!server->Initialize()) {
            std::cerr << "Failed to initialize server" << std::endl;
            return 1;
        }

        std::cout << "Server initialized successfully" << std::endl;
        std::cout << "Listening on port 7069..." << std::endl;

        signal(SIGINT, SignalHandler);
        signal(SIGTERM, SignalHandler);

        std::thread server_thread([server = server.get()]() {
            server->Start();
        });

        while (!g_shutdown) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        server->Stop();

        if (server_thread.joinable()) {
            server_thread.join();
        }

        std::cout << "Server stopped successfully" << std::endl;

        tk_socket_cleanup();
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "Exception caught: " << e.what() << std::endl;
        return 1;
    }
}
