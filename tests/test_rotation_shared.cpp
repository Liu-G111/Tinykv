// MemTable 轮转不能把整表拷来拷去。
// switch_memtable 之后，immutable 列表 / 刷盘线程 / 快照捕获必须共享同一份条目；
// 否则每次取出（oldest_immutable）都要重新复制几十 MB，而它是在 operation_mutex_ 里做的，
// 直接变成写请求的停顿。
#include "test_util.hpp"
#include "core/Memtable.hpp"
#include <algorithm>
#include <chrono>

static uint64_t us_since(const std::chrono::steady_clock::time_point &t0) {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - t0).count());
}

int main() {
    constexpr int kEntries = 8000;      // 8000 × 4KB ≈ 32MB
    const std::string value(4096, 'v');
    const size_t max_size = 24ull * 1024 * 1024; // 低于 32MB 占用，保证 should_flush() 为真

    core::MemTableManager mgr(max_size);
    for (int i = 0; i < kEntries; ++i) {
        CHECK(mgr.Put("key" + std::to_string(i), value, static_cast<uint64_t>(i) + 1));
    }
    CHECK(mgr.should_flush());

    const auto t0 = std::chrono::steady_clock::now();
    auto rotation = mgr.switch_memtable();
    const auto rotate_us = us_since(t0);

    CHECK(rotation.id != 0);
    CHECK(rotation.size() == static_cast<size_t>(kEntries));
    CHECK(mgr.immutable_memtable_count() == 1);

    // 结构性判据：轮转出来的条目被 immutable 列表和调用方共享，不是两份拷贝
    CHECK(rotation.entries != nullptr);
    CHECK(rotation.entries.use_count() >= 2);

    // 行为判据：取最旧 rotation 必须是"拷指针"。复制实现要 10ms 上下。
    uint64_t max_oldest_us = 0;
    for (int i = 0; i < 50; ++i) {
        const auto a = std::chrono::steady_clock::now();
        auto oldest = mgr.oldest_immutable();
        const auto us = us_since(a);
        if (us > max_oldest_us) {
            max_oldest_us = us;
        }
        CHECK(oldest.has_value());
        CHECK(oldest->id == rotation.id);
        CHECK(oldest->size() == static_cast<size_t>(kEntries));
    }

    std::cerr << "[rotation] switch_memtable_us=" << rotate_us
              << " oldest_immutable_max_us=" << max_oldest_us << std::endl;

    CHECK(max_oldest_us < 1000); // < 1ms；复制实现是 10~13ms

    // 数据没被搬坏：活跃 MemTable 已换新，读要走 immutable
    auto got = mgr.Get("key42");
    CHECK(got.has_value());
    CHECK(got->size() == value.size());
    CHECK(!mgr.Get("key_missing").has_value());

    // 快照捕获走的整表拼接接口仍要有正确内容（它本来就按设计复制一份）
    auto all = mgr.immutable_entries();
    CHECK(all.size() == static_cast<size_t>(kEntries));
    CHECK(std::any_of(all.begin(), all.end(), [](const core::Entry &e) {
        return e.key == "key42" && e.value.size() == 4096;
    }));

    std::cout << "rotation_shared OK" << std::endl;
    return 0;
}
