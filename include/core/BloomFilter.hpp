#pragma once

#include <string>
#include <vector>
#include <bitset>
#include <functional>

namespace core
{
    // 简单布隆过滤器实现
    class BloomFilter
    {
    private:
        std::bitset<1024 * 1024> bit_array_; // 1MB位数组
        std::hash<std::string> hash_fn1_;
        std::hash<std::string> hash_fn2_;

        size_t hash1(const std::string &key) const
        {
            return hash_fn1_(key) % bit_array_.size();
        }

        size_t hash2(const std::string &key) const
        {
            return (hash_fn2_(key) / bit_array_.size()) % bit_array_.size();
        }

    public:
        BloomFilter() = default;

        // 添加元素
        void add(const std::string &key)
        {
            bit_array_.set(hash1(key));
            bit_array_.set(hash2(key));
        }

        // 检查元素是否可能存在
        bool might_contain(const std::string &key) const
        {
            return bit_array_.test(hash1(key)) && bit_array_.test(hash2(key));
        }
    };
}