#include "protocol/Response.hpp"
#include <sstream>
#include <algorithm>

namespace protocol
{
    void Response::Reset()
    {
        status_ = ResponseStatus::OK;
        message_.clear();
        value_ = std::nullopt;
        scan_results_.clear();
        has_more_ = false;
        silent_ = false;
    }
    
    // 从RESP格式字符串解析响应（用于测试或特殊情况）
    bool Response::FromRESP(const std::string& resp)
    {
        Reset();
        
        size_t pos = 0;
        
        if (pos >= resp.size()) {
            return false;
        }
        
        char type = resp[pos];
        pos++;
        
        switch (type) {
            case '+': {
                // 状态
                size_t end = resp.find("\r\n", pos);
                if (end == std::string::npos) {
                    return false;
                }
                message_ = resp.substr(pos, end - pos);
                status_ = ResponseStatus::OK;
                return true;
            }
            
            case '-': {
                // 错误
                size_t end = resp.find("\r\n", pos);
                if (end == std::string::npos) {
                    return false;
                }
                message_ = resp.substr(pos, end - pos);
                status_ = ResponseStatus::ERROR;
                return true;
            }
            
            case '$': {
                // 字符串
                size_t end = resp.find("\r\n", pos);
                if (end == std::string::npos) {
                    return false;
                }
                
                std::string len_str = resp.substr(pos, end - pos);
                int len = std::stoi(len_str);
                pos = end + 2;
                
                if (len == -1) {
                    // 空值
                    status_ = ResponseStatus::NOT_FOUND;
                } else {
                    // 有值
                    if (pos + len + 2 > resp.size()) {
                        return false;
                    }
                    value_ = resp.substr(pos, len);
                    status_ = ResponseStatus::OK;
                }
                return true;
            }
            
            case '*': {
                // 数组（用于SCAN结果）
                size_t end = resp.find("\r\n", pos);
                if (end == std::string::npos) {
                    return false;
                }
                
                std::string count_str = resp.substr(pos, end - pos);
                int count = std::stoi(count_str);
                pos = end + 2;
                
                if (count == 0) {
                    // 空结果
                    status_ = ResponseStatus::OK;
                    return true;
                }
                
                // 解析键值对
                for (int i = 0; i < count; i += 2) {
                    // 解析键
                    if (pos >= resp.size() || resp[pos] != '$') {
                        return false;
                    }
                    pos++;
                    
                    end = resp.find("\r\n", pos);
                    if (end == std::string::npos) {
                        return false;
                    }
                    
                    std::string key_len_str = resp.substr(pos, end - pos);
                    int key_len = std::stoi(key_len_str);
                    pos = end + 2;
                    
                    if (pos + key_len + 2 > resp.size()) {
                        return false;
                    }
                    
                    std::string key = resp.substr(pos, key_len);
                    pos += key_len + 2;
                    
                    // 解析值
                    if (pos >= resp.size() || resp[pos] != '$') {
                        return false;
                    }
                    pos++;
                    
                    end = resp.find("\r\n", pos);
                    if (end == std::string::npos) {
                        return false;
                    }
                    
                    std::string value_len_str = resp.substr(pos, end - pos);
                    int value_len = std::stoi(value_len_str);
                    pos = end + 2;
                    
                    if (pos + value_len + 2 > resp.size()) {
                        return false;
                    }
                    
                    std::string value = resp.substr(pos, value_len);
                    pos += value_len + 2;
                    
                    scan_results_.emplace_back(key, value);
                }
                
                status_ = ResponseStatus::OK;
                return true;
            }
            
            default:
                return false;
        }
    }
    
    // 转换为RESP格式字符串
    std::string Response::ToRESP() const
    {
        // 静默响应：不发任何字节（复制命令已经在 handler 里同步发过裸 +OK）
        if (silent_) {
            return "";
        }

        std::stringstream ss;
        
        switch (status_) {
            case ResponseStatus::OK:
                if (value_.has_value()) {
                    // 返回值
                    const std::string& val = value_.value();
                    ss << "$" << val.size() << "\r\n" << val << "\r\n";
                } else if (!scan_results_.empty()) {
                    // 扫描结果
                    int total = scan_results_.size() * 2;
                    ss << "*" << total << "\r\n";
                    
                    for (const auto& [key, value] : scan_results_) {
                        ss << "$" << key.size() << "\r\n" << key << "\r\n";
                        ss << "$" << value.size() << "\r\n" << value << "\r\n";
                    }
                } else {
                    // 状态OK - 使用message内容
                    if (!message_.empty())
                    {
                        ss << "+" << message_ << "\r\n";
                    }
                    else
                    {
                        ss << "+OK\r\n";
                    }
                }
                break;
                
            case ResponseStatus::NOT_FOUND:
                // 键不存在
                ss << "$-1\r\n";
                break;
                
            case ResponseStatus::ERROR:
            case ResponseStatus::INVALID_REQUEST:
            case ResponseStatus::SERVER_ERROR:
                // 错误
                ss << "-" << message_ << "\r\n";
                break;
        }
        
        return ss.str();
    }
}
