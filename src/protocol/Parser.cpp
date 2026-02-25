#include "protocol/Parser.hpp"
#include <sstream>
#include <algorithm>
#include <cctype>
#include <iostream>

namespace protocol
{
    void Parser::Reset()
    {
        buffer_.clear();
        parsed_pos_ = 0;
    }
    
    void Parser::AppendData(const std::string& data)
    {
        buffer_.append(data);
    }
    
    bool Parser::HasCompleteRequest() const
    {
        // 检查是否包含完整的请求
        return buffer_.find("\r\n") != std::string::npos;
    }
    
    bool Parser::ParseRequest(Request& request)
    {
        if (!HasCompleteRequest()) {
            return false;
        }
        
        std::vector<std::string> args;
        size_t pos = 0;
        
        // 解析RESP数组
        if (!ParseArray(args, pos)) {
            return false;
        }
        
        if (args.empty()) {
            return false;
        }
        
        // 设置请求参数
        request.SetArgs(args);
        
        // 更新已解析位置
        parsed_pos_ = pos;
        
        return true;
    }
    
    std::string Parser::SerializeResponse(const Response& response)
    {
        return response.ToRESP();
    }
    
    bool Parser::ParseArray(std::vector<std::string>& args, size_t& pos)
    {
        if (pos >= buffer_.size() || buffer_[pos] != '*') {
            return false;
        }
        
        pos++;
        
        // 查找数组元素数量的结束位置
        size_t end = buffer_.find("\r\n", pos);
        if (end == std::string::npos) {
            return false;
        }
        
        // 解析数组元素数量
        std::string count_str = buffer_.substr(pos, end - pos);
        int count = 0;
        try {
            count = std::stoi(count_str);
        } catch (...) {
            return false;
        }
        
        pos = end + 2; // 跳过\r\n
        // 解析每个元素
        for (int i = 0; i < count; i++) {
            std::string arg;
            if (!ParseString(arg, pos)) {
                return false;
            }
            args.push_back(arg);
        }
        
        return true;
    }
    
    bool Parser::ParseString(std::string& str, size_t& pos)
    {
        if (pos >= buffer_.size()) {
            return false;
        }
        
        char type = buffer_[pos];
        pos++;
        
        if (type == '$') {
            // 处理bulk string
            size_t end = buffer_.find("\r\n", pos);
            if (end == std::string::npos) {
                return false;
            }
            
            // 解析字符串长度
            std::string len_str = buffer_.substr(pos, end - pos);
            int len = 0;
            try {
                len = std::stoi(len_str);
            } catch (...) {
                return false;
            }
            
            pos = end + 2; // 跳过\r\n
            if (len == -1) {
                // 空字符串
                str.clear();
                return true;
            }
            
            // 检查是否有足够的数据
            if (pos + len + 2 > buffer_.size()) {
                return false;
            }
            
            // 提取字符串
            str = buffer_.substr(pos, len);
            pos += len + 2; // 跳过\r\n
            return true;
        } else if (type == '+') {
            // 处理简单字符串
            size_t end = buffer_.find("\r\n", pos);
            if (end == std::string::npos) {
                return false;
            }
            
            str = buffer_.substr(pos, end - pos);
            pos = end + 2; // 跳过\r\n
            return true;
        } else if (type == '-') {
            // 处理错误
            size_t end = buffer_.find("\r\n", pos);
            if (end == std::string::npos) {
                return false;
            }
            
            str = buffer_.substr(pos, end - pos);
            pos = end + 2; // 跳过\r\n
            return true;
        } else if (type == ':') {
            // 处理整数
            size_t end = buffer_.find("\r\n", pos);
            if (end == std::string::npos) {
                return false;
            }
            
            str = buffer_.substr(pos, end - pos);
            pos = end + 2; // 跳过\r\n
            return true;
        }
        
        return false;
    }
    
    bool Parser::ParseInteger(int& value, size_t& pos)
    {
        std::string str;
        if (!ParseString(str, pos)) {
            return false;
        }
        
        try {
            value = std::stoi(str);
            return true;
        } catch (...) {
            return false;
        }
    }
    
    bool Parser::ParseStatus(std::string& status, size_t& pos)
    {
        if (pos >= buffer_.size() || buffer_[pos] != '+') {
            return false;
        }
        
        pos++;
        
        size_t end = buffer_.find("\r\n", pos);
        if (end == std::string::npos) {
            return false;
        }
        
        status = buffer_.substr(pos, end - pos);
        pos = end + 2; // 跳过\r\n
        return true;
    }
    
    bool Parser::ParseError(std::string& error, size_t& pos)
    {
        if (pos >= buffer_.size() || buffer_[pos] != '-') {
            return false;
        }
        
        pos++;
        
        size_t end = buffer_.find("\r\n", pos);
        if (end == std::string::npos) {
            return false;
        }
        
        error = buffer_.substr(pos, end - pos);
        pos = end + 2; // 跳过\r\n
        return true;
    }
    
    void Parser::RemoveParsedData()
    {
        if (parsed_pos_ > 0 && parsed_pos_ <= buffer_.size()) {
            buffer_.erase(0, parsed_pos_);
            parsed_pos_ = 0;
        }
    }
    
    // 辅助函数：将请求转换为RESP格式
    std::string RequestToRESP(const Request& request)
    {
        std::stringstream ss;
        
        const auto& args = request.GetArgs();
        
        // 写入数组头部
        ss << "*" << args.size() << "\r\n";
        
        // 写入每个参数
        for (const auto& arg : args) {
            ss << "$" << arg.size() << "\r\n" << arg << "\r\n";
        }
        
        return ss.str();
    }
    
    // 辅助函数：将RESP格式转换为响应
    bool RESPToResponse(const std::string& resp, Response& response)
    {
        return response.FromRESP(resp);
    }
}
