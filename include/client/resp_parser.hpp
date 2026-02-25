#pragma once

#include <string>
#include <vector>

namespace client {

// RESP协议解析器
class RespParser {
public:
    // 生成RESP字符串
    static std::string EncodeString(const std::string& str);
    
    // 生成RESP数组
    static std::string EncodeArray(const std::vector<std::string>& arr);
    
    // 解析RESP响应
    static std::string DecodeResponse(const std::string& response);
};

} // namespace client