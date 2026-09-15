#include "client/tinykv_client.hpp"
#include <iostream>
#include <cstring>
#include <cstdlib>
#include <cctype>

namespace client {

TinykvClient::TinykvClient(const std::string& ip = "127.0.0.1", int port = 7069)
    : sockfd_(-1), connected_(false) {
    sockfd_ = static_cast<int>(socket(AF_INET, SOCK_STREAM, 0));
    if (sockfd_ < 0) {
        return;
    }

    memset(&server_addr_, 0, sizeof(server_addr_));
    server_addr_.sin_family = AF_INET;
    server_addr_.sin_port = htons(static_cast<u_short>(port));
    if (inet_pton(AF_INET, ip.c_str(), &server_addr_.sin_addr) <= 0) {
        tk_close_fd(sockfd_);
        sockfd_ = -1;
        return;
    }
}

TinykvClient::~TinykvClient() {
    Disconnect();
    if (sockfd_ >= 0) {
        tk_close_fd(sockfd_);
        sockfd_ = -1;
    }
}

bool TinykvClient::Connect() {
    if (sockfd_ < 0) {
        std::cerr << "Error: Invalid socket" << std::endl;
        return false;
    }

    if (connected_) {
        std::cout << "Already connected to server" << std::endl;
        return true;
    }

    if (connect(static_cast<SOCKET>(sockfd_), (struct sockaddr*)&server_addr_, sizeof(server_addr_)) < 0) {
        std::cerr << "connection failed" << std::endl;
        return false;
    }

    connected_ = true;
    return true;
}

void TinykvClient::Disconnect() {
    if (connected_) {
        tk_close_fd(sockfd_);
        sockfd_ = static_cast<int>(socket(AF_INET, SOCK_STREAM, 0));
        connected_ = false;
    }
}

std::string TinykvClient::SendCommand(const std::vector<std::string>& command_parts) {
    if (!connected_) {
        return "Error: Not connected to server";
    }

    std::string request = RespParser::EncodeArray(command_parts);

    ssize_t sent = send(static_cast<SOCKET>(sockfd_), request.c_str(), static_cast<int>(request.size()), 0);
    if (sent < 0) {
        std::cerr << "write failed" << std::endl;
        connected_ = false;
        return "Error: Write failed";
    }

    char buffer[4096] = {0};
    ssize_t received = recv(static_cast<SOCKET>(sockfd_), buffer, sizeof(buffer), 0);
    if (received < 0) {
        std::cerr << "read failed" << std::endl;
        connected_ = false;
        return "Error: Read failed";
    }

    return RespParser::DecodeResponse(std::string(buffer, received));
}

bool TinykvClient::IsConnected() const {
    return connected_;
}

CommandHandler::CommandHandler(TinykvClient& client)
    : client_(client), running_(false) {
}

CommandHandler::~CommandHandler() {
    Stop();
}

void CommandHandler::Start() {
    if (running_) {
        return;
    }

    running_ = true;

    std::cout << "TinyKV Client started" << std::endl;
    std::cout << "Supported commands: SET, GET, DEL, SCAN, PING, INFO, EXIT" << std::endl;

    while (running_) {
        std::string line;
        std::cout << "> ";
        if (!std::getline(std::cin, line)) {
            std::cout << std::endl;
            break;
        }

        if (line.empty()) {
            continue;
        }

        ProcessCommand(line);
    }
}

void CommandHandler::Stop() {
    running_ = false;
}

void CommandHandler::ProcessCommand(const std::string& line) {
    std::vector<std::string> command_parts = SplitCommand(line);

    if (command_parts.empty()) {
        return;
    }

    std::string command = command_parts[0];
    for (char& c : command) {
        c = std::toupper(c);
    }

    if (command == "EXIT") {
        running_ = false;
        std::cout << "Exiting client..." << std::endl;
        return;
    }

    std::string response = client_.SendCommand(command_parts);
    std::cout << response << std::endl;
}

std::vector<std::string> CommandHandler::SplitCommand(const std::string& line) {
    std::vector<std::string> result;
    std::string current_part;
    bool in_quote = false;

    for (char c : line) {
        if (c == '"') {
            in_quote = !in_quote;
        } else if (std::isspace(c) && !in_quote) {
            if (!current_part.empty()) {
                result.push_back(current_part);
                current_part.clear();
            }
        } else {
            current_part += c;
        }
    }

    if (!current_part.empty()) {
        result.push_back(current_part);
    }

    return result;
}

} // namespace client
