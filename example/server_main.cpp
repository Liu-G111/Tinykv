#include <iostream>
#include <thread>
#include <chrono>
#include <string>
#include <memory>
#include <csignal>
#include "server/server.hpp"

std::unique_ptr<Tinykv_Server> server;

// 信号处理函数
std::atomic<bool> g_shutdown(false);

void SignalHandler(int sig)
{
    if (sig == SIGINT || sig == SIGTERM)
    {
        std::cout << "\nShutting down server..." << std::endl;
        g_shutdown = true;
        // 只设置标志，不直接调用Stop()，避免线程安全问题
    }
}

int main(int argc, char* argv[]) {
    try {
        // 解析命令行参数
        std::string config_path = "../lsmConfig.conf"; // 默认配置文件路径
        if (argc > 1) {
            config_path = argv[1];
        }
        
        // 创建服务器实例，使用配置文件
        server = std::make_unique<Tinykv_Server>(config_path.c_str());

        // 初始化服务器
        if (!server->Initialize()) {
            std::cerr << "Failed to initialize server" << std::endl;
            return 1;
        }
        
        std::cout << "Server initialized successfully" << std::endl;
        std::cout << "Listening on port 7069..." << std::endl;

        // 设置信号处理
        signal(SIGINT, SignalHandler);
        signal(SIGTERM, SignalHandler);

        // 启动服务器
        std::thread server_thread([server = server.get()]() {
            server->Start();
        });
        
        // 等待关闭信号
        while (!g_shutdown) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        
        // 停止服务器
        server->Stop();
        
        // 等待服务器线程结束
        if (server_thread.joinable()) {
            server_thread.join();
        }
        
        std::cout << "Server stopped successfully" << std::endl;
        
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "Exception caught: " << e.what() << std::endl;
        return 1;
    }
}