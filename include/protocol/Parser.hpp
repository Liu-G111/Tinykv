#pragma once

#include <string>
#include <vector>
#include <memory>
#include "protocol/Request.hpp"
#include "protocol/Response.hpp"

namespace protocol
{
    // RESP协议解析器
    class Parser
    {
    private:
        std::string buffer_;
        size_t parsed_pos_ = 0;

    public:
        Parser() = default;
        
        // 重置解析器
        void Reset();
        
        // 追加数据到缓冲区
        void AppendData(const std::string& data);
        
        // 获取缓冲区
        const std::string& GetBuffer() const { return buffer_; }
        
        // 解析请求
        bool ParseRequest(Request& request);
        
        // 序列化响应
        std::string SerializeResponse(const Response& response);
        
        // 检查是否有完整的请求
        bool HasCompleteRequest() const;
        
        // 从RESP数组解析
        bool ParseArray(std::vector<std::string>& args, size_t& pos);
        
        // 从RESP字符串解析
        bool ParseString(std::string& str, size_t& pos);
        
        // 从RESP整数解析
        bool ParseInteger(int& value, size_t& pos);
        
        // 解析状态
        bool ParseStatus(std::string& status, size_t& pos);
        
        // 解析错误
        bool ParseError(std::string& error, size_t& pos);
        
        // 获取已解析的字节数
        size_t GetParsedBytes() const { return parsed_pos_; }
        
        // 移除已解析的数据
        void RemoveParsedData();
    };
    
    // 辅助函数：将请求转换为RESP格式
    std::string RequestToRESP(const Request& request);
    
    // 辅助函数：将RESP格式转换为响应
    bool RESPToResponse(const std::string& resp, Response& response);
}
