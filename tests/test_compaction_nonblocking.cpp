// 规格 §12：compaction 的读写阶段不能持有 operation_mutex_。
// 判据：压缩进行时，写请求的单次延迟应保持在毫秒级；
//       若压缩全程持锁，写会被拖到整段压缩结束（几十到几百毫秒）。
#include "test_util.hpp"
#include "core/LSMtree.hpp"
#include <algorithm>
#include <atomic>

int main() {
    auto dir = test::temp_dir("compaction_nonblocking");

    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    cfg.memtable_max_size = 32u * 1024 * 1024;    // 32MB：轮转出一张 32MB 的 L0 表
    cfg.level0_max_tables = 2;                    // L0 满 2 张就压缩，保证压缩足够大
    cfg.sstable_size_limit = 32u * 1024 * 1024;
    cfg.level_base_size = 1024ull * 1024 * 1024;  // 1GB：只压 L0->L1，不引入 L1 压缩干扰
    cfg.max_levels = 3;

    core::LSMtree lsm(cfg);

    // 每条约 4KB。32MB memtable ≈ 8000 条，写 32000 条 ≈ 4 张表 → 至少 2 轮 L0 压缩，
    // 且压缩窗口落在"还在继续写"的区间里。
    constexpr int kEntries = 32000;
    const std::string value(4096, 'v');

    uint64_t max_latency_us = 0;
    int slow_writes = 0;
    int failed_writes = 0;

    for (int i = 0; i < kEntries; ++i) {
        const auto t0 = std::chrono::steady_clock::now();
        const bool ok = lsm.Put("key" + std::to_string(i), value);
        const auto us = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0).count());

        if (!ok) {
            failed_writes++;
        }
        if (us > max_latency_us) {
            max_latency_us = us;
        }
        if (us > 250000) {
            slow_writes++;
        }
    }

    CHECK(test::wait_until([&] { return !lsm.is_compacting(); }, std::chrono::seconds(60)));
    // 等后台刷盘排空，确保数据都进了 SSTable
    CHECK(test::wait_until([&] { return lsm.get_statistics().immutable_memtables == 0; }, std::chrono::seconds(60)));

    auto stats = lsm.get_statistics();
    std::cerr << "[compaction] max_latency_us=" << max_latency_us
              << " slow_writes=" << slow_writes
              << " failed=" << failed_writes
              << " L0=" << stats.level_tables[0]
              << " L1=" << stats.level_tables[1] << std::endl;

    CHECK(failed_writes == 0);
    CHECK(slow_writes == 0);        // 没有任何一次写被压缩长时间挡住
    CHECK(max_latency_us < 250000); // 单次写延迟 < 250ms

    // 锁外压缩不能把数据弄丢：抽样校验压缩后的读路径
    for (int i = 0; i < kEntries; i += 97) {
        const auto got = lsm.Get("key" + std::to_string(i));
        CHECK(got.has_value());
        CHECK(got->size() == value.size());
    }
    CHECK(!lsm.Get("key_missing").has_value());

    // 先停后台线程再删目录：否则压缩/刷盘线程会往已删除的目录里写文件
    CHECK(lsm.close());
    test::remove_dir(dir);
    std::cout << "compaction_nonblocking OK" << std::endl;
    return 0;
}
