#include <iostream>
#include <string>
#include <cstdlib>

#include "client/tinykv_client.hpp"

int main(int argc, char *argv[])
{
    if (argc > 3)
    {
        std::cerr << "Usage: " << argv[0] << " <ip> <port>" << std::endl;
        return 1;
    }
    std::string ip;
    int port;
    if (argc == 3)
    {
        ip = argv[1];
        port = std::stoi(argv[2]);
    }
    else if (argc == 1)
    {
        ip = "127.0.0.1";
        port = 7069;
    }
    // 创建客户端
    client::TinykvClient client(ip, port);

    // 连接到服务器
    if (!client.Connect())
    {
        std::cerr << "Failed to connect to server" << std::endl;
        return 1;
    }

    std::cout << "Connected to TinyKV server at " << ip << ":" << port << std::endl;

    // 创建命令处理器
    client::CommandHandler handler(client);

    // 启动命令处理循环
    handler.Start();

    // 断开连接
    client.Disconnect();

    std::cout << "Disconnected from server" << std::endl;

    return 0;
}