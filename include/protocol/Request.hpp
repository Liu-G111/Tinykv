#pragma once

#include <string>
#include <vector>
#include <memory>

namespace protocol
{
    // 请求类型枚举
    enum class RequestType
    {
        UNKNOWN,
        GET,
        SET,
        DEL,
        SCAN,
        PING,
        PUT = SET, // 别名
        REMOVE = DEL // 别名
    };

    // 请求结构
    class Request
    {
    private:
        RequestType type_;
        std::vector<std::string> args_;
        std::string key_;
        std::string value_;
        std::string start_key_;
        std::string end_key_;
        int count_ = 10;

    public:
        Request() : type_(RequestType::UNKNOWN) {}
        
        // 设置请求类型
        void SetType(RequestType type) { type_ = type; }
        
        // 获取请求类型
        RequestType GetType() const { return type_; }
        
        // 设置参数列表
        void SetArgs(const std::vector<std::string>& args);
        
        // 获取参数列表
        const std::vector<std::string>& GetArgs() const { return args_; }
        
        // 获取键
        const std::string& GetKey() const { return key_; }
        
        // 获取值
        const std::string& GetValue() const { return value_; }
        
        // 获取起始键（用于SCAN）
        const std::string& GetStartKey() const { return start_key_; }
        
        // 获取结束键（用于SCAN）
        const std::string& GetEndKey() const { return end_key_; }
        
        // 获取扫描计数
        int GetCount() const { return count_; }
        
        // 重置请求
        void Reset();
        
        // 判断请求是否有效
        bool IsValid() const { return type_ != RequestType::UNKNOWN; }
    };

    // 请求类型转换
    RequestType StringToRequestType(const std::string& str);
    
    // 请求类型字符串表示
    std::string RequestTypeToString(RequestType type);
}
