#include "protocol/Request.hpp"
#include <algorithm>
#include <cctype>
#include <sstream>

namespace protocol
{
    void Request::SetArgs(const std::vector<std::string>& args)
    {
        args_ = args;
        
        if (args_.empty()) {
            return;
        }
        
        // 设置类型
        type_ = StringToRequestType(args_[0]);
        
        switch (type_) {
            case RequestType::GET:
            case RequestType::DEL: // 包含REMOVE，因为REMOVE是DEL的别名
                if (args_.size() >= 2) {
                    key_ = args_[1];
                }
                break;
                
            case RequestType::SET: // 包含PUT，因为PUT是SET的别名
                if (args_.size() >= 3) {
                    key_ = args_[1];
                    value_ = args_[2];
                }
                break;
                
            case RequestType::SCAN:
                if (args_.size() >= 3) {
                    start_key_ = args_[1];
                    end_key_ = args_[2];
                }
                if (args_.size() >= 4) {
                    try {
                        count_ = std::stoi(args_[3]);
                    } catch (...) {
                        count_ = 10;
                    }
                }
                break;
                
            default:
                break;
        }
    }
    
    void Request::Reset()
    {
        type_ = RequestType::UNKNOWN;
        args_.clear();
        key_.clear();
        value_.clear();
        start_key_.clear();
        end_key_.clear();
        count_ = 10;
    }
    
    // 将字符串转换为请求类型
    RequestType StringToRequestType(const std::string& str)
    {
        // 转换为大写
        std::string upper_str = str;
        std::transform(upper_str.begin(), upper_str.end(), upper_str.begin(), 
                      [](unsigned char c) { return std::toupper(c); });
        
        if (upper_str == "GET") {
            return RequestType::GET;
        } else if (upper_str == "SET" || upper_str == "PUT") {
            return RequestType::SET;
        } else if (upper_str == "DEL" || upper_str == "REMOVE") {
            return RequestType::DEL;
        } else if (upper_str == "SCAN") {
            return RequestType::SCAN;
        }else if (upper_str == "PING") {
            return RequestType::PING;
        }
        
        return RequestType::UNKNOWN;
    }
    
    // 将请求类型转换为字符串
    std::string RequestTypeToString(RequestType type)
    {
        switch (type) {
            case RequestType::GET:
                return "GET";
            case RequestType::SET:
                return "SET";
            case RequestType::DEL:
                return "DEL";
            case RequestType::SCAN:
                return "SCAN";
            case RequestType::PING:
                return "PING";
            default:
                return "UNKNOWN";
        }
    }
}
