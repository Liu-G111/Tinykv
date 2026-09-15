#pragma once

#include <string>
#include <vector>

#include "platform.hpp"
#include "client/resp_parser.hpp"

namespace client {

class TinykvClient {
private:
    int sockfd_;
    struct sockaddr_in server_addr_;
    bool connected_;

public:
    TinykvClient(const std::string& ip, int port);
    ~TinykvClient();

    bool Connect();
    void Disconnect();
    std::string SendCommand(const std::vector<std::string>& command_parts);
    bool IsConnected() const;
};

class CommandHandler {
private:
    TinykvClient& client_;
    bool running_;

public:
    CommandHandler(TinykvClient& client);
    ~CommandHandler();

    void Start();
    void Stop();

private:
    void ProcessCommand(const std::string& line);
    std::vector<std::string> SplitCommand(const std::string& line);
};

} // namespace client
