// 规格 §9.2：快照捕获/持有期间，写请求只被短暂阻塞。
// 若有人在 operation_mutex_ 里做磁盘 IO（复制 SSTable），最大延迟会显著上升。
#include "test_util.hpp"
#include "core/LSMtree.hpp"
#include <algorithm>
#include <atomic>

int main() {
    auto dir = test::temp_dir("snapshot_nonblocking");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;

    core::LSMtree lsm(cfg);

    // 造出足够多的 SSTable，让"复制文件"型的实现明显变慢
    for (int i = 0; i < 60; ++i) {
        CHECK(lsm.Put("k" + std::to_string(i), std::string(512, 'v')));
        auto cap = lsm.BeginSnapshot();   // 每次轮转出一张 L0 表
        CHECK(cap.has_value());
    }
    CHECK(test::wait_until([&] { return lsm.get_statistics().immutable_memtables == 0; }));
    CHECK(lsm.get_statistics().level_tables[0] + lsm.get_statistics().level_tables[1] > 0);

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> max_latency_us{0};
    std::atomic<int> writes{0};

    std::thread writer([&] {
        while (!stop.load()) {
            auto t0 = std::chrono::steady_clock::now();
            lsm.Put("bg", "x");
            auto us = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - t0).count());
            uint64_t prev = max_latency_us.load();
            while (us > prev && !max_latency_us.compare_exchange_weak(prev, us)) {
            }
            writes.fetch_add(1);
        }
    });

    // 连续捕获并持有（模拟"边读活文件边发网络"的窗口）
    for (int round = 0; round < 20; ++round) {
        auto cap = lsm.BeginSnapshot();
        CHECK(cap.has_value());
        CHECK(!cap->tables.empty());
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        cap.reset();
    }

    stop.store(true);
    writer.join();

    std::cerr << "[nonblocking] writes=" << writes.load()
              << " max_latency_us=" << max_latency_us.load() << std::endl;

    CHECK(writes.load() > 10);              // 写线程没有被长时间饿死
    CHECK(max_latency_us.load() < 200000);  // 单次写延迟 < 200ms

    // 先停后台线程再删目录：否则压缩/刷盘线程会往已删除的目录里写文件
    CHECK(lsm.close());
    test::remove_dir(dir);
    std::cout << "snapshot_nonblocking OK" << std::endl;
    return 0;
}
