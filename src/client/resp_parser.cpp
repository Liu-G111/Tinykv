#include "client/resp_parser.hpp"
#include <sstream>

namespace client {

// 生成RESP字符串
std::string RespParser::EncodeString(const std::string& str) {
    return "$" + std::to_string(str.size()) + "\r\n" + str + "\r\n";
}

// 生成RESP数组
std::string RespParser::EncodeArray(const std::vector<std::string>& arr) {
    std::string result = "*" + std::to_string(arr.size()) + "\r\n";
    for (const auto& str : arr) {
        result += EncodeString(str);
    }
    return result;
}

// 解析RESP响应
std::string RespParser::DecodeResponse(const std::string& response) {
    if (response.empty()) {
        return "Error: Empty response";
    }
    
    char type = response[0];
    switch (type) {
        case '+': { // 简单字符串
            size_t pos = response.find("\r\n");
            if (pos == std::string::npos) {
                return "Error: Invalid simple string format";
            }
            return response.substr(1, pos - 1);
        }
        case '-': { // 错误
            size_t pos = response.find("\r\n");
            if (pos == std::string::npos) {
                return "Error: Invalid error format";
            }
            return "Error: " + response.substr(1, pos - 1);
        }
        case '$': { // 批量字符串
            size_t pos1 = response.find("\r\n");
            if (pos1 == std::string::npos) {
                return "Error: Invalid bulk string format";
            }
            
            std::string len_str = response.substr(1, pos1 - 1);
            if (len_str == "-1") {
                return "Error: Key not found";
            }
            
            size_t len = std::stoull(len_str);
            size_t pos2 = pos1 + 2;
            if (pos2 + len + 2 > response.size()) {
                return "Error: Incomplete bulk string";
            }
            return response.substr(pos2, len);
        }
        case '*': { // 数组
            size_t pos = response.find("\r\n");
            if (pos == std::string::npos) {
                return "Error: Invalid array format";
            }
            
            std::string len_str = response.substr(1, pos - 1);
            if (len_str == "-1") {
                return "[]";
            }
            
            size_t len = std::stoull(len_str);
            std::vector<std::string> arr;
            size_t current_pos = pos + 2;
            
            for (size_t i = 0; i < len; ++i) {
                if (current_pos >= response.size()) {
                    return "Error: Invalid array format";
                }
                
                if (response[current_pos] == '$') {
                    size_t next_pos = response.find("\r\n", current_pos);
                    if (next_pos == std::string::npos) {
                        return "Error: Invalid array element format";
                    }
                    
                    std::string elem_len_str = response.substr(current_pos + 1, next_pos - current_pos - 1);
                    size_t elem_len = std::stoull(elem_len_str);
                    size_t elem_pos = next_pos + 2;
                    if (elem_pos + elem_len + 2 > response.size()) {
                        return "Error: Incomplete array element";
                    }
                    std::string elem = response.substr(elem_pos, elem_len);
                    arr.push_back(elem);
                    current_pos = elem_pos + elem_len + 2;
                } else {
                    return "Error: Unsupported array element type";
                }
            }
            
            std::string result = "[";
            for (size_t i = 0; i < arr.size(); ++i) {
                result += "\"" + arr[i] + "\"";
                if (i < arr.size() - 1) {
                    result += ", ";
                }
            }
            result += "]";
            return result;
        }
        case ':': { // 整数
            size_t pos = response.find("\r\n");
            if (pos == std::string::npos) {
                return "Error: Invalid integer format";
            }
            return response.substr(1, pos - 1);
        }
        default:
            return "Error: Unknown response type";
    }
}

} // namespace client