#pragma once

#include <string>
#include <vector>
#include <optional>
#include <memory>

namespace protocol
{
    // 响应状态枚举
    enum class ResponseStatus
    {
        OK,
        ERROR,
        NOT_FOUND,
        INVALID_REQUEST,
        SERVER_ERROR
    };

    // 响应结构
    class Response
    {
    private:
        ResponseStatus status_;
        std::string message_;
        std::optional<std::string> value_;
        std::vector<std::pair<std::string, std::string>> scan_results_;
        bool has_more_ = false;
        bool silent_ = false; // 静默响应：调用方已经自己发过字节，不再生成响应

    public:
        Response() : status_(ResponseStatus::OK) {}
        
        // 设置状态
        void SetStatus(ResponseStatus status) { status_ = status; }
        
        // 获取状态
        ResponseStatus GetStatus() const { return status_; }
        
        // 设置消息
        void SetMessage(const std::string& message) { message_ = message; }
        
        // 获取消息
        const std::string& GetMessage() const { return message_; }
        
        // 设置值（用于GET响应）
        void SetValue(const std::string& value) { value_ = value; }
        
        // 获取值
        const std::optional<std::string>& GetValue() const { return value_; }
        
        // 设置扫描结果（用于SCAN响应）
        void SetScanResults(const std::vector<std::pair<std::string, std::string>>& results) { scan_results_ = results; }
        
        // 添加扫描结果
        void AddScanResult(const std::string& key, const std::string& value) { scan_results_.emplace_back(key, value); }
        
        // 获取扫描结果
        const std::vector<std::pair<std::string, std::string>>& GetScanResults() const { return scan_results_; }
        
        // 设置是否有更多结果（用于SCAN）
        void SetHasMore(bool has_more) { has_more_ = has_more; }
        
        // 判断是否有更多结果
        bool HasMore() const { return has_more_; }

        // 静默：复制类命令自己同步发送了应答，Reactor 不要再发第二次
        void SetSilent(bool silent) { silent_ = silent; }
        bool silent() const { return silent_; }
        
        // 重置响应
        void Reset();
        
        // 从RESP格式字符串解析响应（用于测试或特殊情况）
        bool FromRESP(const std::string& resp);
        
        // 转换为RESP格式字符串
        std::string ToRESP() const;
    };
}
