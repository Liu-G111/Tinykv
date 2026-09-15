#include <iostream>
#include <string>
#include <cstdlib>
#include "platform.hpp"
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

    tk_socket_init();

    client::TinykvClient client(ip, port);

    if (!client.Connect())
    {
        std::cerr << "Failed to connect to server" << std::endl;
        return 1;
    }

    std::cout << "Connected to TinyKV server at " << ip << ":" << port << std::endl;

    client::CommandHandler handler(client);
    handler.Start();

    client.Disconnect();

    std::cout << "Disconnected from server" << std::endl;

    tk_socket_cleanup();
    return 0;
}
