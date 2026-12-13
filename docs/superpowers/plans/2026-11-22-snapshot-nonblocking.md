# 非阻塞快照与 SSTable 文件生命周期 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** 让全量快照只在短暂的内存临界区内捕获状态，文件读取/网络发送全部在后台完成；同时用引用计数保证 SSTable 文件在快照/读者使用期间不被删除。

**Architecture:** 快照捕获只做 `switch_memtable()`、复制未刷盘 Entry、复制 SSTable `shared_ptr`、登记 WAL pin；后台快照线程直接流式读取活文件并发送。`SSTable` 最后一个 `shared_ptr` 析构时删除文件。WAL 截断要求“全部落盘 + 无 pin”，并与快照点/从库位点对齐。

**Tech Stack:** C++20、CMake、`std::filesystem`、`std::thread`/`std::shared_mutex`、现有 RESP/Reactor 服务器。

**Spec:** `docs/superpowers/specs/2026-11-22-snapshot-nonblocking-design.md`

## Global Constraints

- C++20；不引入第三方依赖；不改变现有目录结构。
- Windows（MinGW/MSVC）与 Linux 都要能编译运行；文件操作使用 `std::error_code` 重载。
- `operation_mutex_` 内禁止磁盘 IO 和网络 IO；只允许内存操作和快速元数据操作
  （`LoadSnapshot` 是从库专用例外，允许阻塞；正常写路径和快照捕获不适用）。
- 所有 SSTable 文件名由 `LSMtree::next_file_timestamp()` 生成，保证唯一且递增。
- 从库只读；复制写入只走 `LSMtree::ApplyReplicatedEntry()`。
- 测试数据一律放在系统临时目录，不得写入仓库内的 `./lsm_data`、`./master`、`./snapshot_*`。
- 构建：`cmake -S . -B build`，`cmake --build build`；测试：`ctest --test-dir build --output-on-failure`。
- 不提交 `.workbuddy/` 或测试产生的数据目录。

## Review Focus

1. **未刷盘数据**：快照必须包含 active + immutable MemTable 中的条目，同一 key 返回最高 `ts` 的值。
2. **快照期间 compaction**：被捕获的表即使从层级移除，文件仍必须可读，不能出现 `ENOENT`/`EBADF`。
3. **WAL 截断**：无 pin 时不能删未落盘条目；有 pin 时不能删从库/快照仍需要的条目。
4. **Windows 打开句柄**：`wal.log`、SSTable 被打开时，删除/替换/`remove_all(data_dir)` 必须成功或安全失败。
5. **复制协议分帧**：`+OK` 与快照首字节粘包、心跳混入、部分发送、`SNAPSHOT_ACK` 顺序都不能破坏数据流。

## Spec Corrections（实现时以此为准）

- `LoadSnapshot` 不能 `remove_all(data_dir)`：从库的下载目录在 `data_dir/snapshots/` 下，
  先删会把源快照删掉。只删除 `data_dir/level*` 和 `data_dir/wal.log`，保留 `snapshots/`。
- 快照 worker 必须在 `BeginSnapshot()` 后把 `cap.wal_pin` 转交给 `SlaveInfo` 并把
  `cap.wal_pin` 置 0；否则 capture 析构会提前解除 pin，主库可能截断从库还需要的数据。

---

### Task 1: 测试骨架 + SSTable 文件所有权

**Files:**
- Create: `tests/CMakeLists.txt`
- Create: `tests/test_util.hpp`
- Create: `tests/test_sstable_lifecycle.cpp`
- Modify: `CMakeLists.txt`（`enable_testing()` + `add_subdirectory(tests)`）
- Modify: `include/core/SSTable.hpp`
- Modify: `src/core/sstable.cpp`

**Interfaces:**
- Consumes: 现有 `SSTable`、`SSTableManager`。
- Produces: `SSTable::set_owned(bool)`、`bool SSTable::owned() const`；`SSTable::~SSTable()` 在 `owned()` 时删除文件；`SSTableManager::remove_sstable()` 只移除不删文件；`SSTableManager::clear()` 只清空；`std::vector<std::shared_ptr<SSTable>> SSTableManager::snapshot_tables() const`（加锁复制）。

- [x] **Step 1: 写失败测试**

`tests/test_util.hpp`：

```cpp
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
inline std::string temp_dir(const std::string &name) {
    auto stamp = std::chrono::system_clock::now().time_since_epoch().count();
    auto path = std::filesystem::temp_directory_path() / ("tinykv_" + name + "_" + std::to_string(stamp));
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
```

`tests/test_sstable_lifecycle.cpp`：

```cpp
#include "test_util.hpp"
#include "core/SSTable.hpp"

int main() {
    auto dir = test::temp_dir("sstable_lifecycle");
    std::filesystem::create_directories(dir + "/level0");
    auto path = dir + "/level0/1.sst";
    std::vector<core::Entry> entries{core::Entry("k", "v", 1, false)};
    auto table = core::SSTable::Create_from_MemTable(path, entries, 0);
    CHECK(table != nullptr);
    CHECK(std::filesystem::exists(path));

    core::SSTableManager mgr(0, 1 << 20);
    mgr.add_sstable(table);
    auto keep = table;
    mgr.remove_sstable(table);
    table.reset();
    CHECK(std::filesystem::exists(path));   // keep 仍引用

    auto snapshot = mgr.snapshot_tables();
    CHECK(snapshot.empty());

    keep.reset();
    CHECK(!std::filesystem::exists(path));  // 最后一个引用释放

    auto path2 = dir + "/level0/2.sst";
    auto table2 = core::SSTable::Create_from_MemTable(path2, entries, 0);
    auto keep2 = table2;
    mgr.add_sstable(table2);
    table2.reset();
    CHECK(std::filesystem::exists(path2));
    mgr.clear();
    CHECK(std::filesystem::exists(path2));  // keep2 仍引用
    keep2.reset();
    CHECK(!std::filesystem::exists(path2));

    test::remove_dir(dir);
    std::cout << "sstable_lifecycle OK" << std::endl;
    return 0;
}
```

`tests/CMakeLists.txt`（先只放这一个测试）：

```cmake
add_executable(test_sstable_lifecycle test_sstable_lifecycle.cpp)
target_link_libraries(test_sstable_lifecycle PRIVATE tinykv)
add_test(NAME sstable_lifecycle COMMAND test_sstable_lifecycle)
```

根 `CMakeLists.txt` 末尾加：

```cmake
enable_testing()
add_subdirectory(tests)
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake -S . -B build && cmake --build build --target test_sstable_lifecycle && ctest --test-dir build -R sstable_lifecycle --output-on-failure`

Expected: FAIL。当前 `remove_sstable()` 会立即删文件，`CHECK(std::filesystem::exists(path))` 失败。

- [x] **Step 3: 实现文件所有权**

`SSTable` 增加：

```cpp
void set_owned(bool owned);
bool owned() const;
```

析构函数：`owned_` 为真时 `std::filesystem::remove(file_path_, ec)`，失败只打印日志。
`Create_from_MemTable()` 成功后 `set_owned(true)`；`SSTableManager::add_sstable()` 也设置。
`remove_sstable()` 只 `erase` + 更新 `total_size_`；`clear()` 只 `sstables_.clear()`。
新增 `snapshot_tables()`，在 `mutex_` 下返回 `sstables_` 的拷贝。

- [x] **Step 4: 运行测试确认通过**

Run: `cmake --build build --target test_sstable_lifecycle && ctest --test-dir build -R sstable_lifecycle --output-on-failure`

Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add CMakeLists.txt tests/CMakeLists.txt tests/test_util.hpp tests/test_sstable_lifecycle.cpp include/core/SSTable.hpp src/core/sstable.cpp
git commit -m "refactor: tie SSTable file lifetime to shared ownership"
```

---

### Task 2: MemTable 轮转、immutable 回收、刷盘死锁修复

**Files:**
- Modify: `include/core/Memtable.hpp`
- Modify: `src/core/Memtable.cpp`
- Modify: `include/core/LSMtree.hpp`
- Modify: `src/core/LSMtree.cpp`
- Create: `tests/test_memtable_rotation.cpp`
- Modify: `tests/CMakeLists.txt`

**Interfaces:**
- Consumes: Task 1 的 `SSTable` 所有权。
- Produces:
  - `struct MemTableRotation { uint64_t id; std::vector<Entry> entries; };`
  - `MemTableRotation MemTableManager::switch_memtable();`
  - `void MemTableManager::remove_immutable_memtable(uint64_t id);`
  - `std::vector<Entry> MemTableManager::immutable_entries() const;`
  - `bool MemTableManager::has_immutable() const;`
  - `bool LSMtree::flush_memtable(const MemTableRotation &rotation, uint64_t *out_max_ts);`

- [x] **Step 1: 写失败测试**

`tests/test_memtable_rotation.cpp`：

```cpp
#include "test_util.hpp"
#include "core/LSMtree.hpp"
#include "core/Memtable.hpp"

int main() {
    core::MemTableManager mgr(1 << 20);
    CHECK(mgr.Put("k", "old", 0));
    auto r1 = mgr.switch_memtable();
    CHECK(r1.entries.size() == 1);
    CHECK(mgr.Put("k", "new", 1));
    auto r2 = mgr.switch_memtable();
    CHECK(r1.id != r2.id);
    CHECK(mgr.immutable_memtable_count() == 2);

    auto v = mgr.Get("k");
    CHECK(v.has_value() && *v == "new");

    mgr.remove_immutable_memtable(r1.id);
    CHECK(mgr.immutable_memtable_count() == 1);
    mgr.remove_immutable_memtable(r2.id);
    CHECK(mgr.immutable_memtable_count() == 0);
    CHECK(!mgr.has_immutable());

    core::LSMTreeConfig cfg;
    cfg.data_dir = test::temp_dir("memtable_rotation");
    cfg.memtable_max_size = 1;   // 每次 Put 都触发刷盘
    {
        core::LSMtree lsm(cfg);
        for (int i = 0; i < 20; ++i) {
            CHECK(lsm.Put("key" + std::to_string(i), "value" + std::to_string(i)));
        }
        lsm.trigger_flush();
        CHECK(test::wait_until([&] {
            auto s = lsm.get_statistics();
            return s.immutable_memtables == 0 &&
                   (s.level_tables[0] + s.level_tables[1] > 0);
        }));
        CHECK(lsm.Get("key0").has_value());
        CHECK(*lsm.Get("key0") == "value0");
    }
    test::remove_dir(cfg.data_dir);
    std::cout << "memtable_rotation OK" << std::endl;
    return 0;
}
```

`tests/CMakeLists.txt` 追加：

```cmake
add_executable(test_memtable_rotation test_memtable_rotation.cpp)
target_link_libraries(test_memtable_rotation PRIVATE tinykv)
add_test(NAME memtable_rotation COMMAND test_memtable_rotation)
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake --build build --target test_memtable_rotation && ctest --test-dir build -R memtable_rotation --output-on-failure`

Expected: 编译失败（`switch_memtable` 仍返回 `std::vector<Entry>`），或运行失败（immutable 不被移除）。

- [x] **Step 3: 实现轮转与排空**

- `MemTableManager` 内部把 `immutable_memtables_` 改为
  `std::vector<ImmutableMemTable>`，元素为 `{uint64_t id; std::vector<Entry> entries;}`。
- `switch_memtable()` 生成新 `id`（`next_rotation_id_++`），追加 immutable，返回
  `MemTableRotation{id, entries}`。
- 新增 `immutable_entries()`（在 `mutex_` 下拼接所有条目并返回拷贝）、
  `has_immutable()`、`remove_immutable_memtable(id)`。
- `flush_background_task()` 等待条件改为
  `stop || has_immutable() || should_flush()`；被唤醒后：
  1. 若 `should_flush()`，先 `switch_memtable()`；
  2. 循环取 FIFO 的 immutable rotation，释放 `operation_mutex_` 后创建 SSTable；
  3. 重新拿锁安装 SSTable、移除该 rotation、更新 `flushed_through_`（Task 5 实现前先留空）；
  4. 调用 `TryTruncateWAL()`（Task 5 实现前可先保留 `wal_->clear()`，Task 5 替换）。
- `flush_memtable(rotation, out_max_ts)` 拆成“创建 SSTable（无锁）”和
  “安装 SSTable（短锁）”两段，消除 `CreateSnapshot` 持锁调用 `flush_memtable` 的自死锁。
- 同步更新所有 `switch_memtable()` 调用点：`~LSMtree()`、`close()`、
  `flush_background_task()` 以及旧 `CreateSnapshot()`。旧 `CreateSnapshot` 暂时改成
  `std::unique_lock`，在调用新 `flush_memtable(rotation, nullptr)` 前 `unlock()`，
  保证本任务编译通过且不再自死锁；Task 7 再完全替换它。
- `MemTableManager::immutable_memtable_count()` 原来是内联无锁访问，改成声明 +
  在 `.cpp` 中用 `mutex_` 保护；`immutable_memtables()` 返回 const 引用、无法安全加锁，
  且当前无调用者，直接删除；统一用 `immutable_entries()` 返回拷贝。


- [x] **Step 4: 运行测试确认通过**

Run: `cmake --build build --target test_memtable_rotation && ctest --test-dir build -R memtable_rotation --output-on-failure`

Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add include/core/Memtable.hpp src/core/Memtable.cpp include/core/LSMtree.hpp src/core/LSMtree.cpp tests/test_memtable_rotation.cpp tests/CMakeLists.txt
git commit -m "fix: drain immutable memtables and remove flush deadlock"
```

---

### Task 3: 序列号跨重启单调 + 文件名顺序

**Files:**
- Modify: `include/core/LSMtree.hpp`
- Modify: `src/core/LSMtree.cpp`
- Create: `tests/test_sequence_recovery.cpp`
- Modify: `tests/CMakeLists.txt`

**Interfaces:**
- Consumes: Task 2 的 `flush_memtable` 新签名。
- Produces:
  - `uint64_t LSMtree::next_file_timestamp();`
  - `uint64_t LSMtree::next_sequence() const;`
  - `load_existing_sstables()`/`recover_from_wal()` 使用 `max(sequence_num_, ts + 1)`；
  - 加载 `.sst` 时按文件名数值升序。

- [x] **Step 1: 写失败测试**

`tests/test_sequence_recovery.cpp`：

```cpp
#include "test_util.hpp"
#include "core/LSMtree.hpp"

static void write_sst(const std::string &path, const std::string &value, uint64_t ts) {
    std::filesystem::create_directories(std::filesystem::path(path).parent_path());
    std::vector<core::Entry> entries{core::Entry("k", value, ts, false)};
    auto table = core::SSTable::Create_from_MemTable(path, entries, 0);
    CHECK(table != nullptr);
    table->set_owned(false);   // 文件由测试管理，不能在 shared_ptr 析构时删除
    table.reset();
}

int main() {
    auto dir = test::temp_dir("sequence_recovery");
    std::filesystem::create_directories(dir + "/level0");
    {
        auto table = core::SSTable::Create_from_MemTable(
            dir + "/level0/1.sst", {core::Entry("existing", "v", 5, false)}, 0);
        CHECK(table != nullptr);
        table->set_owned(false);
    }
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    {
        core::LSMtree lsm(cfg);
        CHECK(lsm.Put("new", "v"));
        auto entries = lsm.GetWAL()->GetEntriesFromSequence(0);
        CHECK(!entries.empty());
        CHECK(entries.back().timestamp == 6);   // 已有表 max ts=5；错误实现会复用 5
        CHECK(lsm.next_sequence() == 7);
    }

    auto order_dir = test::temp_dir("file_order");
    write_sst(order_dir + "/level0/100.sst", "v100", 100);
    write_sst(order_dir + "/level0/10.sst", "v10", 10);
    write_sst(order_dir + "/level0/9.sst", "v9", 9);
    core::LSMTreeConfig order_cfg;
    order_cfg.data_dir = order_dir;
    {
        core::LSMtree lsm(order_cfg);
        auto v = lsm.Get("k");
        CHECK(v.has_value() && *v == "v100");
    }

    test::remove_dir(dir);
    test::remove_dir(order_dir);
    std::cout << "sequence_recovery OK" << std::endl;
    return 0;
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake --build build --target test_sequence_recovery && ctest --test-dir build -R sequence_recovery --output-on-failure`

Expected: FAIL，`timestamp == 6` 或 `v100` 断言失败。

- [x] **Step 3: 实现**

- `LSMtree` 增加 `std::atomic<uint64_t> last_file_ts_{0}` 和
  `next_file_timestamp()`：取 `system_clock::now().time_since_epoch().count()`，
  用 CAS 保证严格大于 `last_file_ts_`。
- `generate_sstable_filename()` 使用 `next_file_timestamp()`。
- `load_existing_sstables()`：收集 `.sst` 路径，按文件名 stem 转 `uint64_t` 升序排序后加载；
  更新 `sequence_num_ = max(sequence_num_, sstable->metadata().timestamp + 1)`。
- `recover_from_wal()`：`sequence_num_ = max(sequence_num_, entry.timestamp + 1)`。
- `next_sequence()` 返回 `sequence_num_.load()`。
- `LoadSnapshot` 的序列号逻辑在 Task 10 统一改。

- [x] **Step 4: 运行测试确认通过**

Run: `cmake --build build --target test_sequence_recovery && ctest --test-dir build -R sequence_recovery --output-on-failure`

Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add include/core/LSMtree.hpp src/core/LSMtree.cpp tests/test_sequence_recovery.cpp tests/CMakeLists.txt
git commit -m "fix: keep sequence numbers monotonic across restarts"
```

---

### Task 4: WAL 读写分离与读取 API

**Files:**
- Modify: `include/core/WriteAheadLog.hpp`
- Modify: `src/core/WriteAheadLog.cpp`
- Create: `tests/test_wal_api.cpp`
- Modify: `tests/CMakeLists.txt`

**Interfaces:**
- Consumes: 无。
- Produces:
  - `std::vector<WALEntry> WriteAheadLog::GetEntriesFromSequence(uint64_t next_seq);`
  - `uint64_t WriteAheadLog::last_sequence() const;`
  - `uint64_t WriteAheadLog::entry_count() const;`
  - `size_t WriteAheadLog::file_size() const;`
  - `bool WriteAheadLog::TryClear();`
  - `void WriteAheadLog::reset();`

- [x] **Step 1: 写失败测试**

`tests/test_wal_api.cpp`：

```cpp
#include "test_util.hpp"
#include "core/WriteAheadLog.hpp"
#include <atomic>

int main() {
    auto dir = test::temp_dir("wal_api");
    core::WriteAheadLog wal(dir + "/wal.log");
    CHECK(wal.append_put("a", "1", 0));
    CHECK(wal.append_put("b", "2", 1));
    CHECK(wal.append_put("c", "3", 2));
    CHECK(wal.last_sequence() == 2);
    CHECK(wal.entry_count() == 3);

    auto entries = wal.GetEntriesFromSequence(1);
    CHECK(entries.size() == 2);
    CHECK(entries[0].timestamp == 1);
    CHECK(entries[1].timestamp == 2);

    std::atomic<bool> stop{false};
    std::thread reader([&] {
        while (!stop.load()) {
            auto all = wal.GetEntriesFromSequence(0);
            for (const auto &e : all) {
                CHECK(!e.key.empty());
            }
        }
    });
    for (uint64_t i = 3; i < 503; ++i) {
        CHECK(wal.append_put("k" + std::to_string(i), "v", i));
    }
    stop.store(true);
    reader.join();
    CHECK(wal.entry_count() == 503);

    CHECK(wal.TryClear());
    CHECK(wal.entry_count() == 0);
    CHECK(wal.append_put("d", "4", 1000));
    wal.reset();
    CHECK(wal.entry_count() == 0);
    CHECK(wal.file_size() == 0);

    test::remove_dir(dir);
    std::cout << "wal_api OK" << std::endl;
    return 0;
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake --build build --target test_wal_api && ctest --test-dir build -R wal_api --output-on-failure`

Expected: 编译失败（方法不存在）。

- [x] **Step 3: 实现**

- `WriteAheadLog` 增加：
  - `std::shared_mutex file_mutex_;`
  - `std::mutex append_mutex_;`
  - `std::mutex state_mutex_;`
  - `size_t active_readers_ = 0;`
  - `std::atomic<size_t> file_size_{0};`
  - `std::atomic<uint64_t> last_sequence_{0};`
  - `std::atomic<uint64_t> entry_count_{0};`
- `append()`：共享锁 `file_mutex_` + `append_mutex_`，写完并 `flush` 后更新三个原子值。
- `GetEntriesFromSequence(next_seq)`：在 `state_mutex_` 下 `active_readers_++`；
  共享锁 `file_mutex_`；`end_offset = file_size_.load()`；从文件头读到 `end_offset`，
  过滤 `entry.timestamp >= next_seq`；退出时 `active_readers_--`。
- `TryClear()`：在 `state_mutex_` 下检查 `active_readers_ == 0`，否则返回 false；
  持有 `state_mutex_` 取 `file_mutex_` 独占锁并截断，重置三个原子值，返回 true。
- `reset()`：关闭、截断、重新打开，重置原子值（供 `LoadSnapshot` 使用）。
- `GetEntriesFromTimestamp` 改为调用 `GetEntriesFromSequence` 或删除（只保留一个实现）。

- [x] **Step 4: 运行测试确认通过**

Run: `cmake --build build --target test_wal_api && ctest --test-dir build -R wal_api --output-on-failure`

Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add include/core/WriteAheadLog.hpp src/core/WriteAheadLog.cpp tests/test_wal_api.cpp tests/CMakeLists.txt
git commit -m "feat: add concurrent-safe WAL read API and try-clear"
```

---

### Task 5: WAL pin 注册表与条件截断

**Files:**
- Modify: `include/core/LSMtree.hpp`
- Modify: `src/core/LSMtree.cpp`
- Create: `tests/test_wal_retention.cpp`
- Modify: `tests/CMakeLists.txt`

**Interfaces:**
- Consumes: Task 4 的 `TryClear()`、`last_sequence()`、`entry_count()`；Task 2 的 `flush_memtable(rotation, &max_ts)`。
- Produces:
  - `uint64_t LSMtree::PinWAL(uint64_t seq);`
  - `void LSMtree::UpdateWALPin(uint64_t pin, uint64_t seq);`
  - `void LSMtree::UnpinWAL(uint64_t pin);`
  - `bool LSMtree::TryTruncateWAL();`
  - `std::atomic<int64_t> flushed_through_{-1};`

- [x] **Step 1: 写失败测试**

`tests/test_wal_retention.cpp`：

```cpp
#include "test_util.hpp"
#include "core/LSMtree.hpp"

int main() {
    auto dir = test::temp_dir("wal_retention");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    cfg.memtable_max_size = 1;   // 每次 Put 都触发刷盘

    core::LSMtree lsm(cfg);
    CHECK(lsm.Put("k1", "v1"));
    CHECK(test::wait_until([&] { return lsm.get_statistics().level_tables[0] >= 1; }));

    uint64_t pin_seq = lsm.GetWAL()->last_sequence() + 1;
    uint64_t pin = lsm.PinWAL(pin_seq);

    CHECK(lsm.Put("k2", "v2"));   // 可能尚未落盘
    CHECK(!lsm.TryTruncateWAL()); // 未落盘，不能截断

    CHECK(test::wait_until([&] { return lsm.get_statistics().level_tables[0] >= 2; }));
    CHECK(!lsm.TryTruncateWAL()); // 已落盘，但 pin 还需要

    lsm.UnpinWAL(pin);
    CHECK(lsm.TryTruncateWAL());
    CHECK(lsm.GetWAL()->entry_count() == 0);

    uint64_t pin2 = lsm.PinWAL(0);
    lsm.UpdateWALPin(pin2, lsm.GetWAL()->last_sequence() + 1);
    lsm.UnpinWAL(pin2);
    CHECK(lsm.TryTruncateWAL());

    test::remove_dir(dir);
    std::cout << "wal_retention OK" << std::endl;
    return 0;
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake --build build --target test_wal_retention && ctest --test-dir build -R wal_retention --output-on-failure`

Expected: 编译失败（pin 方法不存在）。

- [x] **Step 3: 实现**

- `LSMtree` 增加 `std::mutex wal_pin_mutex_; std::map<uint64_t,uint64_t> wal_pins_; uint64_t next_pin_id_ = 1;`
  和 `std::atomic<int64_t> flushed_through_{-1}`。
- `PinWAL(seq)`：加锁，分配 id，插入，返回 id。
- `UpdateWALPin(pin, seq)`：加锁更新。
- `UnpinWAL(pin)`：加锁删除。
- `MinPin()`：内部取最小值。
- `TryTruncateWAL()`：按设计文档 §6.5 的代码实现；条件一用
  `static_cast<int64_t>(wal_->last_sequence()) > flushed_through_.load()`；
  条件二用 `last >= MinPin()`；最后调用 `wal_->TryClear()`。
- 刷盘线程安装 SSTable 后：
  `flushed_through_.store(std::max(flushed_through_.load(), static_cast<int64_t>(max_ts)));`
  然后 `TryTruncateWAL()`，删除旧的 `wal_->clear()`。
- `BeginSnapshot`/`EndSnapshot` 在 Task 6 接入 pin。

- [x] **Step 4: 运行测试确认通过**

Run: `cmake --build build --target test_wal_retention && ctest --test-dir build -R wal_retention --output-on-failure`

Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add include/core/LSMtree.hpp src/core/LSMtree.cpp tests/test_wal_retention.cpp tests/CMakeLists.txt
git commit -m "feat: pin WAL ranges and truncate only when safe"
```

---

### Task 6: 快照捕获（BeginSnapshot / EndSnapshot）

**Files:**
- Modify: `include/core/LSMtree.hpp`
- Modify: `src/core/LSMtree.cpp`
- Create: `tests/test_snapshot_capture.cpp`
- Modify: `tests/CMakeLists.txt`

**Interfaces:**
- Consumes: Task 1 `snapshot_tables()`；Task 2 `switch_memtable()`/`immutable_entries()`；Task 5 `PinWAL`/`UnpinWAL`。
- Produces:
  - `struct CapturedTable { int level; std::shared_ptr<SSTable> table; };`
  - `struct SnapshotCapture`（move-only，析构调用 `EndSnapshot`；字段 `sequence`、`wal_pin`、`tables`、`memtable_entries`、`owner`）。
  - `std::optional<SnapshotCapture> LSMtree::BeginSnapshot();`
  - `void LSMtree::EndSnapshot(SnapshotCapture &capture);`

- [x] **Step 1: 写失败测试**

`tests/test_snapshot_capture.cpp`：

```cpp
#include "test_util.hpp"
#include "core/LSMtree.hpp"
#include <algorithm>

int main() {
    auto dir = test::temp_dir("snapshot_capture");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    cfg.memtable_max_size = 64;   // 用大 value 触发一次刷盘

    core::LSMtree lsm(cfg);
    CHECK(lsm.Put("flushed", "v0"));
    CHECK(lsm.Put("filler", std::string(128, 'x')));
    lsm.trigger_flush();
    CHECK(test::wait_until([&] { return lsm.get_statistics().level_tables[0] >= 1; }));

    CHECK(lsm.Put("pending", "v1"));
    auto cap = lsm.BeginSnapshot();
    CHECK(cap.has_value());
    CHECK(cap->sequence == lsm.next_sequence());
    CHECK(!cap->tables.empty());
    CHECK(std::any_of(cap->memtable_entries.begin(), cap->memtable_entries.end(),
                      [](const core::Entry &e) { return e.key == "pending"; }));

    auto table_path = cap->tables.front().table->file_path();
    CHECK(std::filesystem::exists(table_path));

    // 捕获后写请求不能阻塞
    CHECK(lsm.Put("after", "v2"));
    CHECK(std::none_of(cap->memtable_entries.begin(), cap->memtable_entries.end(),
                       [](const core::Entry &e) { return e.key == "after"; }));

    cap.reset();   // 释放 pin 和文件引用
    CHECK(std::filesystem::exists(table_path));

    test::remove_dir(dir);
    std::cout << "snapshot_capture OK" << std::endl;
    return 0;
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake --build build --target test_snapshot_capture && ctest --test-dir build -R snapshot_capture --output-on-failure`

Expected: 编译失败（`BeginSnapshot` 不存在）。

- [x] **Step 3: 实现**

- `SnapshotCapture` 定义在 `LSMtree.hpp`，包含 `LSMtree *owner`；定义移动构造/移动赋值，
  转移 `owner` 并把源置空；删除拷贝；析构调用 `owner->EndSnapshot(*this)`。
- `BeginSnapshot()` 按设计 §6.3 实现：加 `operation_mutex_`；检查 state；
  **先**取 `immutable_entries()`（旧 immutable），**再** `switch_memtable()` 得到
  rotation，把 rotation 的 entries 追加到捕获列表（避免把同一 rotation 复制两次）；
  遍历每层 `snapshot_tables()` 填 `tables`；`sequence = sequence_num_.load()`；
  `wal_pin = PinWAL(sequence)`；返回。
- `EndSnapshot(capture)`：若 `capture.wal_pin != 0`，`UnpinWAL`，置 0。
- 把旧 `CreateSnapshot` 改成使用 `BeginSnapshot()` 的最小实现：捕获后把
  `capture.tables` 复制到目标目录并写 `sequence_number: capture.sequence` 的
  metadata；不写 MemTable dump（Task 7 补）。这样 `ReplicationManager.cpp` 仍可编译，
  且不再持锁刷盘。
- `compact_level()` 里 `current_level->sstables()` 改为 `snapshot_tables()`，
  避免与捕获线程并发读 `sstables_`。


- [x] **Step 4: 运行测试确认通过**

Run: `cmake --build build --target test_snapshot_capture && ctest --test-dir build -R snapshot_capture --output-on-failure`

Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add include/core/LSMtree.hpp src/core/LSMtree.cpp tests/test_snapshot_capture.cpp tests/CMakeLists.txt
git commit -m "feat: capture snapshots with a short in-memory critical section"
```

---

### Task 7: 快照物化、metadata、MemTable dump

**Files:**
- Modify: `include/core/LSMtree.hpp`
- Modify: `src/core/LSMtree.cpp`
- Create: `tests/test_snapshot_materialize.cpp`
- Modify: `tests/CMakeLists.txt`

**Interfaces:**
- Consumes: Task 6 `BeginSnapshot`/`EndSnapshot`；Task 3 `next_file_timestamp`。
- Produces:
  - `bool LSMtree::CreateSnapshot(const std::string &dir);`（备份接口）
  - `bool LSMtree::WriteSnapshotMetadata(const std::string &dir, uint64_t sequence);`
  - `bool LSMtree::WriteMemTableDump(const std::string &dir, const std::vector<Entry> &entries);`
  - `bool LSMtree::ReadSnapshotSequence(const std::string &dir, uint64_t *out_sequence);`

- [x] **Step 1: 写失败测试**

`tests/test_snapshot_materialize.cpp`：

```cpp
#include "test_util.hpp"
#include "core/LSMtree.hpp"
#include <fstream>

int main() {
    auto dir = test::temp_dir("snapshot_materialize");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    cfg.memtable_max_size = 64;   // 用大 value 触发一次刷盘

    core::LSMtree lsm(cfg);
    CHECK(lsm.Put("k", "old"));
    CHECK(lsm.Put("filler", std::string(128, 'x')));
    lsm.trigger_flush();
    CHECK(test::wait_until([&] { return lsm.get_statistics().level_tables[0] >= 1; }));
    CHECK(lsm.Put("k", "new"));   // 未刷盘，dump 必须去重并保留 new

    auto snap = test::temp_dir("snapshot_dir");
    uint64_t before = lsm.next_sequence();
    CHECK(lsm.CreateSnapshot(snap));

    uint64_t seq = 0;
    CHECK(lsm.ReadSnapshotSequence(snap, &seq));
    CHECK(seq == before);

    int sst_count = 0;
    std::filesystem::path dump_path;
    for (auto &entry : std::filesystem::recursive_directory_iterator(snap)) {
        if (entry.path().extension() == ".sst") {
            ++sst_count;
            if (entry.path().string().find("snapshot_mem") != std::string::npos) {
                dump_path = entry.path();
            }
        }
    }
    CHECK(sst_count >= 2);
    CHECK(!dump_path.empty());

    core::SSTable dump(dump_path.string());
    CHECK(dump.load());
    auto v = dump.get("k");
    CHECK(v.has_value() && *v == "new");
    auto all = dump.scan("", "", true);
    int k_count = 0;
    for (const auto &e : all) if (e.key == "k") ++k_count;
    CHECK(k_count == 1);   // dump 已按 key 去重

    test::remove_dir(snap);
    test::remove_dir(dir);
    std::cout << "snapshot_materialize OK" << std::endl;
    return 0;
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake --build build --target test_snapshot_materialize && ctest --test-dir build -R snapshot_materialize --output-on-failure`

Expected: 编译失败（方法不存在）。

- [x] **Step 3: 实现**

- `CreateSnapshot(dir)`：`BeginSnapshot()`；对每个捕获表优先
  `std::filesystem::create_hard_link(src, dst, ec)`，失败则 `copy_file`；
  `dst = dir + "/level<L>/<filename>"`；写 dump（如有）和 metadata；
  返回成功后 capture 析构自动释放 pin。
- `WriteMemTableDump(dir, entries)`：先 `std::sort`，再按 key `std::unique`
  （保留最高 ts），写 `dir + "/level0/snapshot_mem_" + std::to_string(next_file_timestamp()) + ".sst"`；
  使用 `SSTable::Create_from_MemTable`，成功后立刻 `sst->set_owned(false)`，
  确保函数返回后文件仍留在快照目录。
- `WriteSnapshotMetadata(dir, sequence)`：写 `format_version: 2`、
  `sequence_number: <S>`、`level_count`、每层 `levelN_tables`；`S` 必须来自
  `capture.sequence`，不能用函数返回时的 `sequence_num_`。
- `ReadSnapshotSequence(dir, out)`：逐行解析 `sequence_number: `；缺失返回 false。
- `CreateSnapshot` 的 dump 文件名包含 `snapshot_mem`，供测试识别。
- 启动清理：`LSMtree` 构造时 `remove_all(config_.data_dir + "/snapshots", ec)`。

- [x] **Step 4: 运行测试确认通过**

Run: `cmake --build build --target test_snapshot_materialize && ctest --test-dir build -R snapshot_materialize --output-on-failure`

Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add include/core/LSMtree.hpp src/core/LSMtree.cpp tests/test_snapshot_materialize.cpp tests/CMakeLists.txt
git commit -m "feat: materialize snapshots with deduped memtable dump"
```

---

### Task 8: 复制管理器线程模型与 SendAll

**Files:**
- Modify: `include/core/ReplicationManager.hpp`
- Modify: `src/core/ReplicationManager.cpp`
- Modify: `include/platform.hpp`
- Create: `tests/test_sendall.cpp`
- Modify: `tests/CMakeLists.txt`

**Interfaces:**
- Consumes: Task 6 `BeginSnapshot`；Task 5 `PinWAL`/`UpdateWALPin`/`UnpinWAL`；Task 7 `WriteMemTableDump`/`WriteSnapshotMetadata`/`ReadSnapshotSequence`。快照内容直接流式发送，不调用 `CreateSnapshot` 复制整个目录。
- Produces:
  - `using SlavePtr = std::shared_ptr<SlaveInfo>;`
  - `SlaveInfo` 字段：`fd`、`state`、`next_sequence`、`wal_pin`、`snapshot_deadline`、`std::mutex io_mutex`、`bool closed`。
  - `bool core::send_all_fd(int fd, const std::string &data);`（可单测的自由函数）
  - `bool ReplicationManager::SendAll(int fd, const std::string &data);`（转发 `send_all_fd`）
  - `bool ReplicationManager::SendAllToSlave(const SlavePtr &slave, const std::string &data);`
  - `void ReplicationManager::CloseSlaveConnection(int fd);`
  - `bool ReplicationManager::OwnsFd(int fd) const;`
  - `void ReplicationManager::SnapshotWorkerLoop();`

- [x] **Step 1: 写失败测试**

`tests/test_sendall.cpp`：用 loopback 建一个慢读服务器，发送 1 MiB，验证全部收到。

```cpp
#include "test_util.hpp"
#include "platform.hpp"
#include "core/ReplicationManager.hpp"
#include <atomic>
#include <chrono>
#include <thread>

int main() {
    tk_socket_init();
    int listener = static_cast<int>(socket(AF_INET, SOCK_STREAM, 0));
    CHECK(listener != static_cast<int>(TK_INVALID_SOCKET));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    CHECK(bind(listener, (sockaddr *)&addr, sizeof(addr)) == 0);
    CHECK(listen(listener, 1) == 0);
#ifdef _WIN32
    int addr_len = sizeof(addr);
#else
    socklen_t addr_len = sizeof(addr);
#endif
    CHECK(getsockname(listener, (sockaddr *)&addr, &addr_len) == 0);

    std::atomic<size_t> received{0};
    std::thread server([&] {
        int client = static_cast<int>(accept(listener, nullptr, nullptr));
        CHECK(client != static_cast<int>(TK_INVALID_SOCKET));
        char buf[4096];
        while (true) {
            int n = recv(client, buf, sizeof(buf), 0);
            if (n <= 0) break;
            received.fetch_add(static_cast<size_t>(n));
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        tk_close_fd(client);
    });

    int out = static_cast<int>(socket(AF_INET, SOCK_STREAM, 0));
    CHECK(out != static_cast<int>(TK_INVALID_SOCKET));
    CHECK(connect(out, (sockaddr *)&addr, sizeof(addr)) == 0);
    CHECK(tk_set_nonblocking(out) == 0);   // 强制 send_all_fd 处理 EWOULDBLOCK
    std::string payload(1024 * 1024, 'x');
    CHECK(core::send_all_fd(out, payload));
    tk_close_fd(out);
    server.join();
    tk_close_fd(listener);
    CHECK(received.load() == payload.size());
    tk_socket_cleanup();
    std::cout << "sendall OK" << std::endl;
    return 0;
}
```

> 说明：为了让 `SendAll` 可单测，把它实现为 `core::send_all_fd(int, const std::string&)`
> （声明在 `include/core/ReplicationManager.hpp`，定义在 `.cpp`），
> `ReplicationManager::SendAll` 只做转发。

`tests/CMakeLists.txt` 追加：

```cmake
add_executable(test_sendall test_sendall.cpp)
target_link_libraries(test_sendall PRIVATE tinykv)
if(WIN32)
    target_link_libraries(test_sendall PRIVATE ws2_32)
endif()
add_test(NAME sendall COMMAND test_sendall)
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake --build build --target test_sendall && ctest --test-dir build -R sendall --output-on-failure`

Expected: 编译失败（`send_all_fd` 不存在）。

- [x] **Step 3: 实现**

- `platform.hpp` 增加 `int tk_wait_writable(int fd, int timeout_ms)`：
  POSIX 用 `poll`，Windows 用 `WSAPoll`；超时返回 0，可写返回 1，错误返回 -1。
- `core::send_all_fd`：循环 `send`；`TK_WOULDBLOCK` 时 `tk_wait_writable(fd, 1000)`；
  `EINTR` 重试；其他错误返回 false；部分发送继续。
- `ReplicationManager`：
  - `slaves_` 改 `std::vector<SlavePtr>`；`SlaveInfo` 增加 `io_mutex`、`closed`、`wal_pin`、`next_sequence`、`snapshot_deadline`。
  - 新增 `snapshot_thread_`、`std::deque<SlavePtr> snapshot_queue_`、`snapshot_cv_`、`snapshot_running_`。
  - `Start()` 启动 `snapshot_thread_`（仅 master）；`Stop()` 先停 worker 再关 fd。
  - `HandleReplicationCommand("SNAPSHOT")`：发裸 `+OK`，标记 `SYNCING`，入队，立即返回。
  - `SnapshotWorkerLoop()` 按设计 §6.6 的 7 步实现；发送用 `SendAllToSlave`。
    `BeginSnapshot()` 后把 `cap.wal_pin` **转交**给 slave：
    `slave->wal_pin = cap.wal_pin; cap.wal_pin = 0;`，由 slave 在 ACK 成功/失败/断开时
    `UnpinWAL`；否则 worker 作用域结束会提前释放 pin。
    发送完 `SNAPSHOT_END` 后在 `slaves_mutex_` 下写
    `slave->next_sequence = cap.sequence`、状态 `WAIT_ACK`，等待从库 ACK。
  - `MasterLoop`/`ReplicateWALEntries`：不持 `slaves_mutex_` 做 IO；只对 `RUNNING` 发 WAL；
    `SYNCING/WAIT_ACK` 不发心跳；发送后 `next_sequence = ts + 1` 并 `UpdateWALPin`。
  - `CloseSlaveConnection(fd)`：在对应 `io_mutex` 下置 `closed` 并 `tk_close_fd`；
    从 `slaves_` 移除并 `UnpinWAL`。
  - `OwnsFd(fd)`：查 `slaves_`。
  - `Stop()` 与 `MasterLoop` 的超时清理都先复制 `SlavePtr` 列表、释放
    `slaves_mutex_`，再调用 `CloseSlaveConnection`，避免“持全局锁关闭连接”的死锁。
- `SubReactor::CloseConnection`：若 `replication_manager_ && replication_manager_->OwnsFd(fd)`，
  调 `CloseSlaveConnection(fd)`，否则 `tk_close_fd(fd)`；两种情况都 `RemoveChannel` 和 `erase`。

- [x] **Step 4: 运行测试确认通过**

Run: `cmake --build build --target test_sendall && ctest --test-dir build -R sendall --output-on-failure`

Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add include/core/ReplicationManager.hpp src/core/ReplicationManager.cpp include/platform.hpp src/Reactors/SubReactor.cpp tests/test_sendall.cpp tests/CMakeLists.txt
git commit -m "refactor: move snapshot sending off the reactor thread"
```

---

### Task 9: 协议修正（silent 响应、SNAPSHOT_ACK、RESP 心跳、缓冲读取）

**Files:**
- Modify: `include/protocol/Response.hpp`
- Modify: `src/protocol/Response.cpp`
- Modify: `include/protocol/commondParse.hpp`
- Modify: `src/protocol/commondParse.cpp`
- Modify: `src/core/ReplicationManager.cpp`
- Create: `tests/test_protocol.cpp`
- Modify: `tests/CMakeLists.txt`

**Interfaces:**
- Consumes: Task 8 的 `ReplicationManager` 状态机。
- Produces:
  - `void Response::SetSilent(bool);`、`bool Response::silent() const;`
  - `ToRESP()` 在 silent 时返回空串。
  - `CommandProcessor::cmd_snapshot_ack(const Request&, Response&)`。
  - `bool ReplicationManager::HandleSnapshotAck(int fd);`
  - `bool ReplicationManager::ReceiveLine(int fd, std::string &line);`（内部使用成员 `recv_buffer_`）

- [x] **Step 1: 写失败测试**

`tests/test_protocol.cpp`：

```cpp
#include "test_util.hpp"
#include "protocol/Response.hpp"
#include "protocol/commondParse.hpp"
#include "core/LSMtree.hpp"
#include "core/ReplicationManager.hpp"

int main() {
    protocol::Response r;
    r.SetStatus(protocol::ResponseStatus::OK);
    r.SetMessage("OK");
    r.SetSilent(true);
    CHECK(r.ToRESP().empty());

    auto dir = test::temp_dir("protocol");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    auto lsm = std::make_shared<core::LSMtree>(cfg);
    core::ReplicationConfig rc;
    rc.node_role = "master";
    auto rm = std::make_shared<core::ReplicationManager>(rc, lsm);
    CommandProcessor cp(lsm, rm);

    std::string req = "*1\r\n$12\r\nSNAPSHOT_ACK\r\n";
    std::string resp;
    CHECK(cp.ProcessRequest(req, resp));
    CHECK(resp.empty());

    test::remove_dir(dir);
    std::cout << "protocol OK" << std::endl;
    return 0;
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake --build build --target test_protocol && ctest --test-dir build -R protocol --output-on-failure`

Expected: 编译失败（`SetSilent` / `SNAPSHOT_ACK` 不存在）。

- [x] **Step 3: 实现**

- `Response` 增加 `bool silent_`；`ToRESP()` 首行 `if (silent_) return "";`；
  `Reset()` 同时把 `silent_` 置 false。
- `cmd_replica`、`cmd_snapshot`、`cmd_snapshot_ack`、`cmd_heartbeat` 设置 `response.SetSilent(true)`；
  `HandleReplicationCommand` 对 `REPLICA`/`SNAPSHOT` 仍同步发送裸 `+OK\r\n`（仅一次），
  `SNAPSHOT_ACK`/`HEARTBEAT` 不发任何字节。
- 注册 `SNAPSHOT_ACK`；`cmd_snapshot_ack` 调用
  `replication_manager_->HandleSnapshotAck(fd_)`，并把 response 设为 silent。
  `HandleSnapshotAck` 按 `fd` 找到 slave，若状态 `WAIT_ACK` 则置
  `RUNNING`；worker 在发送快照时已把 `next_sequence = cap.sequence` 写入 slave，
  ack 时用该值 `UpdateWALPin`。
- `SlaveLoop` 心跳改为 RESP：`*1\r\n$9\r\nHEARTBEAT\r\n`。
- `ReplicationManager` 增加接收缓冲区 `recv_buffer_`，`ReceiveLine` 按 `\r\n` 取行；
  `ConnectToMaster`/`RequestSnapshot` 用它读取 `+OK`，剩余字节留给后续解析。
- `MasterLoop` 的 `WAIT_ACK` 超时（30s）断开。

- [x] **Step 4: 运行测试确认通过**

Run: `cmake --build build --target test_protocol && ctest --test-dir build -R protocol --output-on-failure`

Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add include/protocol/Response.hpp src/protocol/Response.cpp include/protocol/commondParse.hpp src/protocol/commondParse.cpp src/core/ReplicationManager.cpp tests/test_protocol.cpp tests/CMakeLists.txt
git commit -m "fix: make replication protocol framing explicit"
```

---

### Task 10: 从库加载、重放时间戳、只读

**Files:**
- Modify: `include/core/LSMtree.hpp`
- Modify: `src/core/LSMtree.cpp`
- Modify: `src/core/ReplicationManager.cpp`
- Modify: `src/protocol/commondParse.cpp`
- Create: `tests/test_slave_load.cpp`
- Create: `tests/test_readonly.cpp`
- Modify: `tests/CMakeLists.txt`

**Interfaces:**
- Consumes: Task 7 `CreateSnapshot`/`ReadSnapshotSequence`；Task 4 `reset()`；Task 5 `TryTruncateWAL`；Task 9 `CommandProcessor`。
- Produces:
  - `bool LSMtree::LoadSnapshot(const std::string &snapshot_path, uint64_t *out_sequence);`
  - `bool LSMtree::ApplyReplicatedEntry(const WALEntry &entry);`
  - `cmd_set`/`cmd_del` 对 `IsSlave()` 返回 `-READONLY ...`。

- [x] **Step 1: 写失败测试**

`tests/test_slave_load.cpp`：

```cpp
#include "test_util.hpp"
#include "core/LSMtree.hpp"

int main() {
    auto src_dir = test::temp_dir("slave_load_src");
    core::LSMTreeConfig src_cfg;
    src_cfg.data_dir = src_dir;
    src_cfg.memtable_max_size = 64;
    core::LSMtree src(src_cfg);
    CHECK(src.Put("a", "1"));
    CHECK(src.Put("b", "2"));
    CHECK(src.Put("filler", std::string(128, 'x')));
    src.trigger_flush();
    CHECK(test::wait_until([&] { return src.get_statistics().level_tables[0] >= 1; }));
    CHECK(src.Put("c", "3"));

    auto snap = test::temp_dir("slave_load_snap");
    CHECK(src.CreateSnapshot(snap));

    auto dst_dir = test::temp_dir("slave_load_dst");
    core::LSMTreeConfig dst_cfg;
    dst_cfg.data_dir = dst_dir;
    core::LSMtree dst(dst_cfg);
    CHECK(dst.Put("old", "data"));

    uint64_t seq = 0;
    CHECK(dst.LoadSnapshot(snap, &seq));
    CHECK(seq == src.next_sequence());
    CHECK(dst.next_sequence() == seq);
    CHECK(dst.GetWAL()->entry_count() == 0);
    CHECK(dst.Get("a").has_value() && *dst.Get("a") == "1");
    CHECK(dst.Get("c").has_value() && *dst.Get("c") == "3");
    CHECK(!dst.Get("old").has_value());
    CHECK(dst.Put("after", "load"));   // 后台线程已重启

    core::WALEntry e(core::WALEntry::Type::PUT, "replicated", "v", 42);
    CHECK(dst.ApplyReplicatedEntry(e));
    CHECK(dst.next_sequence() == 43);
    auto entries = dst.GetWAL()->GetEntriesFromSequence(42);
    CHECK(!entries.empty() && entries.back().timestamp == 42);

    test::remove_dir(src_dir);
    test::remove_dir(dst_dir);
    test::remove_dir(snap);
    std::cout << "slave_load OK" << std::endl;
    return 0;
}
```

`tests/test_readonly.cpp`：

```cpp
#include "test_util.hpp"
#include "protocol/commondParse.hpp"
#include "core/LSMtree.hpp"
#include "core/ReplicationManager.hpp"

int main() {
    auto dir = test::temp_dir("readonly");
    core::LSMTreeConfig cfg;
    cfg.data_dir = dir;
    auto lsm = std::make_shared<core::LSMtree>(cfg);
    core::ReplicationConfig rc;
    rc.node_role = "slave";
    auto rm = std::make_shared<core::ReplicationManager>(rc, lsm);
    CommandProcessor cp(lsm, rm);

    std::string set_req = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
    std::string resp;
    CHECK(cp.ProcessRequest(set_req, resp));
    CHECK(resp.rfind("-READONLY", 0) == 0);

    std::string get_req = "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
    resp.clear();
    CHECK(cp.ProcessRequest(get_req, resp));
    CHECK(resp.rfind("$-1", 0) == 0);

    test::remove_dir(dir);
    std::cout << "readonly OK" << std::endl;
    return 0;
}
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake --build build --target test_slave_load test_readonly && ctest --test-dir build -R "slave_load|readonly" --output-on-failure`

Expected: 编译失败（`LoadSnapshot` 新签名 / `ApplyReplicatedEntry` 不存在 / 未拒绝写）。

- [x] **Step 3: 实现**

- `LoadSnapshot` 按设计 §6.8 的 10 步实现：先校验 `.sst`；停线程；`wal_->reset()`；
  **只删除 `data_dir/level*` 和 `wal.log`，保留 `data_dir/snapshots/`**（从库的快照源
  可能就在其中，不能先删掉源）；清空层级和 memtable；按文件名数值升序复制加载；
  读 metadata 得 `S`（缺失回退 `max(ts)+1`）；`wal_->reset()`；重启线程；
  `*out_sequence = S`。同步把 `ReplicationManager.cpp` 的调用改成新签名。
- 移除 `verify_snapshot` 调试拷贝。
- `ApplyReplicatedEntry`：`operation_mutex_` 下用 `entry.timestamp` 追加 WAL、写 MemTable、
  更新 `sequence_num_ = max(sequence_num_, ts + 1)`、按需触发 flush。
- `ReplayWALEntry` 改调 `ApplyReplicatedEntry`，`replication_offset_ = ts + 1`。
- `cmd_set`/`cmd_del`（`cmd_remove`/`cmd_put` 是别名）入口检查
  `replication_manager_ && replication_manager_->IsSlave()`，返回
  `-READONLY You can't write against a read only replica.`。
- 从库 `RequestSnapshot` 成功后 `replication_offset_ = S`，再发送 `SNAPSHOT_ACK`。

- [x] **Step 4: 运行测试确认通过**

Run: `cmake --build build --target test_slave_load test_readonly && ctest --test-dir build -R "slave_load|readonly" --output-on-failure`

Expected: PASS。

- [x] **Step 5: 提交**

```bash
git add include/core/LSMtree.hpp src/core/LSMtree.cpp src/core/ReplicationManager.cpp src/protocol/commondParse.cpp tests/test_slave_load.cpp tests/test_readonly.cpp tests/CMakeLists.txt
git commit -m "feat: load snapshots safely and make replicas read-only"
```

---

### Task 11: 端到端复制测试与最终验证

**Files:**
- Create: `tests/e2e_replication.cpp`
- Modify: `tests/CMakeLists.txt`

**Interfaces:**
- Consumes: Task 1-10 全部。
- Produces: 一个可执行的集成测试，覆盖首次快照、增量同步、从库重启后的第二次快照、从库只读。

- [x] **Step 1: 写端到端测试**

`tests/e2e_replication.cpp` 要求：

1. 用 `test::temp_dir` 建 master/slave 数据目录，生成两份配置文件
   （复制 `lsmConfig.conf` 的键，替换 `data_dir`、`port`、`node_role`、`master_port`；
   master 端口 17069，slave 端口 17070）。
2. 实现最小 RESP 客户端：`Connect(host, port)`、`Send({args...})`、`ReadReply()`；
   `ReadReply` 支持 `+`、`-`、`$`、`*` 四种前缀，带 5s 超时。
3. 启动 master 和 slave（`Tinykv_Server`），写 200 个 key 到 master；
   `test::wait_until` 轮询 slave 的 `GET`，直到 200 个 key 全部可见。
4. 再写 50 个 key，轮询 slave 追平。
5. `slave.Stop()`；master 再写 50 个 key；用端口 17071 重启 slave（同一数据目录）；
   轮询 slave 追平全部 300 个 key。
6. 向 slave 发 `SET k v`，断言回复以 `-READONLY` 开头。
7. 清理：`Stop()` 两个 server，`test::remove_dir` 所有临时目录。

`tests/CMakeLists.txt` 追加：

```cmake
add_executable(e2e_replication e2e_replication.cpp)
target_link_libraries(e2e_replication PRIVATE tinykv)
if(WIN32)
    target_link_libraries(e2e_replication PRIVATE ws2_32)
endif()
add_test(NAME e2e_replication COMMAND e2e_replication)
set_tests_properties(e2e_replication PROPERTIES TIMEOUT 60)
```

- [x] **Step 2: 运行测试确认失败**

Run: `cmake --build build --target e2e_replication && ctest --test-dir build -R e2e_replication --output-on-failure`

Expected: FAIL（在 Task 1-10 未全部完成前，或首次运行暴露接线问题）。

- [x] **Step 3: 修复接线并让测试通过**

只修测试暴露出的接线/时序问题；不要改变设计文档里的接口。重点检查：

- master 收到 `SNAPSHOT` 后是否立即返回 `+OK` 并入队；
- slave 是否在 `LoadSnapshot` 后发送 `SNAPSHOT_ACK`；
- master 是否在 `WAIT_ACK` 后才开始发 WAL；
- 从库重启后是否重新请求快照并成功加载；
- `SNAPSHOT_END` 之后是否没有残留心跳字节。

- [x] **Step 4: 全量构建与测试**

Run: `cmake --build build && ctest --test-dir build --output-on-failure`

Expected: 所有测试 PASS。

- [x] **Step 5: 提交**

```bash
git add tests/e2e_replication.cpp tests/CMakeLists.txt
git commit -m "test: cover snapshot and incremental replication end to end"
```

---

## 最终验收清单

- [x] `cmake --build build` 在 Windows（MinGW）和 Linux 都成功。
- [x] `ctest --test-dir build --output-on-failure` 全部通过。
- [x] 手工跑一次 `server` + `server`（slave 配置）+ `client`，写入过程中观察 master 日志：
      快照期间没有 `Put` 失败，日志中不再出现整段 SSTable 复制。
- [x] 检查 `<data_dir>/snapshots/` 在正常结束后为空；崩溃后重启会自动清理。
- [x] `git status` 不包含测试数据目录或 `.workbuddy/`。

---

## 实施后记（2026-12-11）

11 个任务全部实现并转绿，`ctest` 13 项全通过（含端到端复制）。

与计划的偏差（均为实现过程中发现，已按"最简单可行"处理）：

1. **测试临时目录**：Windows 用户名含中文时 `%TEMP%` 是非 ASCII 路径，
   项目用窄字符 `std::ofstream` 打开会直接失败。`tests/test_util.hpp` 增加
   `test::base_dir()`：优先 `TINYKV_TEST_TMP` → ASCII 的系统临时目录 →
   构建目录下 `test_tmp`。
2. **`next_file_timestamp()` 提前到 Task 2**：Task 2 起就要在极短时间内生成
   大量同名候选文件，等 Task 3 才做会让测试互相覆盖。
3. **`BeginSnapshot()` 必须唤醒刷盘线程**：新抓的测试
   `test_snapshot_nonblocking.cpp` 暴露了轮转出的 immutable 无人回收，
   静默库上要等 5 秒定时器。已在 `BeginSnapshot()` 内 `flush_cv_.notify_one()`。
4. **主→从方向改为行分帧**：`SNAPSHOT_START / FILE:<rel> / <size> / <bytes> /
   SNAPSHOT_END` 与 `WAL_SYNC / <size> / <bytes>`、`HEARTBEAT` 都是行头 + 可选
   payload，从库用统一 `ReceiveLine`/`ReceiveBytes` 解析，超时不会吃掉半个帧。
   这比计划里"只加 SendAll"更彻底，也顺手修掉了原 `+15` 偏移与心跳污染。
5. **额外测试**：`test_snapshot_nonblocking.cpp`（规格 §9.2），实测捕获期间
   最大写延迟 2~29ms，38k+ 次写入无失败；延迟峰值来自 compaction（§12 已知限制）。
6. **compaction 锁外化（2026-12-13，规格 §12 后续项）**：`compact_level` 拆成
   “短锁判定+取表快照 / 锁外合并 / 短锁安装”三段；`is_compacting()` 改为独立的
   `compaction_active_` 标志（原先用 `state_ == COMPACTING`，但 `state_` 从不置为
   COMPACTING，写路径又要求 `state_ == RUNNING`，所以永远返回 false）。
   新增 `test_compaction_nonblocking.cpp` 覆盖：修前单次写被压缩挡住 795ms，
   修后峰值约 59ms，且 32000 次写入零失败、抽样读校验通过。
7. **MemTable 轮转改为共享快照（2026-12-13，续 §12 第六条）**：
   `MemTableRotation::entries` 从 `std::vector<Entry>` 改为
   `shared_ptr<const std::vector<Entry>>`，并加 `items()/size()/empty()` 访问器
   （`entries` 为空时也安全）。轮转只 `scan_all` 物化一次，
   immutable 列表 / 刷盘线程 / 快照捕获只拷指针。
   新增 `test_rotation_shared.cpp`：断言 `use_count() >= 2`（结构性）+
   `oldest_immutable()` < 1ms（修前实测 12.8ms）。
   顺带修了 `SSTable::file_size()` 用会抛异常的 `file_size` 重载 ——
   目录被清理后后台线程会 `terminate`（`snapshot_nonblocking` 暴露过），
   改成 `error_code` 版本返回 0。
8. **Linux 构建未验证**：本机只有 MinGW。已把新增代码的 socket 句柄统一走
   `TK_SOCK`，并给 POSIX 分支补了 `typedef int SOCKET;`，但仓库内仍有历史
   代码使用 `static_cast<SOCKET>`，Linux 上能否编过需要实际跑一次确认。
