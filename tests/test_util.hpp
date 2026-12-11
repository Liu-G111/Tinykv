#pragma once
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>

#define CHECK(cond) do { \
    if (!(cond)) { \
        std::cerr << __FILE__ << ":" << __LINE__ << " CHECK failed: " #cond << std::endl; \
        std::abort(); \
    } \
} while (0)

namespace test {

// 选择一个 ASCII 可用的临时根目录。
// 原因：Windows 上项目用窄字符 std::ofstream 打开路径，libstdc++ 走 fopen，
// 当路径含中文（例如用户名是中文时的 %TEMP%）时会直接失败。
// 优先级：TINYKV_TEST_TMP 环境变量 > 系统临时目录（仅当全 ASCII）> 构建目录下的 test_tmp。
inline const std::string &base_dir() {
    static const std::string base = [] {
        auto is_ascii = [](const std::string &s) {
            for (unsigned char c : s) {
                if (c >= 128) return false;
            }
            return true;
        };
        auto prepare = [](const std::string &p) {
            std::error_code ec;
            std::filesystem::create_directories(p, ec);
            return p;
        };
        if (const char *env = std::getenv("TINYKV_TEST_TMP"); env != nullptr && *env != '\0') {
            return prepare(env);
        }
        auto sys = std::filesystem::temp_directory_path().string();
        if (is_ascii(sys)) {
            return prepare(sys);
        }
        return prepare(std::filesystem::current_path().string() + "/test_tmp");
    }();
    return base;
}

inline std::string temp_dir(const std::string &name) {
    auto stamp = std::chrono::system_clock::now().time_since_epoch().count();
    auto path = std::filesystem::path(base_dir()) / ("tinykv_" + name + "_" + std::to_string(stamp));
    std::filesystem::create_directories(path);
    return path.string();
}
inline void remove_dir(const std::string &path) {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
}
template <typename Pred>
bool wait_until(Pred pred, std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return pred();
}
} // namespace test
