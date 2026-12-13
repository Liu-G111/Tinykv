# 非阻塞快照与 SSTable 文件生命周期设计

- 日期：2026-11-22
- 状态：已实现（2026-12-11）
- 范围：主节点全量快照、SSTable 文件生命周期、快照与 WAL 增量的衔接
- 代码基线：`219d91c feat: Windows cross-platform support`

## 1. 背景

当前全量快照由 `LSMtree::CreateSnapshot()`（`src/core/LSMtree.cpp:697`）完成，整个函数持有
`operation_mutex_`：

1. `switch_memtable()` 并同步 `flush_memtable()`；
2. 逐个 `std::filesystem::copy_file` 复制所有 SSTable；
3. 写 `snapshot.metadata`。

`Put/Remove/Get/Scan` 都要拿同一把 `operation_mutex_`，所以快照期间所有读写都被阻塞，
阻塞时间与数据总量成正比。

另外，`SendSnapshot()` 是在 SubReactor 的事件循环线程里同步执行的
（`cmd_snapshot` → `HandleReplicationCommand` → `SendSnapshot`），网络传输期间同一个
SubReactor 上的其他连接也会停住。

## 2. 目标与非目标

### 2.1 目标

1. 快照捕获阶段只持 `operation_mutex_` 做内存操作（切换 MemTable、复制未刷盘条目、
   复制 SSTable 的 `shared_ptr`），**不持锁做磁盘 IO 或网络 IO**。
2. 快照期间写请求只被短暂阻塞（通常为切换 MemTable 和复制未刷盘数据的时间）。
3. SSTable 文件在仍有读者或快照引用时不被删除；最后一个引用释放后自动删除。
4. 快照点 `S` 与后续 WAL 增量无缝衔接，不丢写、不重放已包含在快照里的数据。
5. Linux 与 Windows 都能工作；不依赖硬链接（硬链接仅作为可选备份接口的加速手段）。
6. 快照传输不占用 SubReactor 事件循环线程。

### 2.2 非目标

- 不改变 `Get/Scan` 仍与写串行的现状（`operation_mutex_` 不做细粒度拆分）。
- 不解决 compaction 长时间持 `operation_mutex_` 的问题（另一个独立问题，见 §12）。
  → 后续单独完成（2026-12-13，见 §12 第一条）。
- 不实现多段 WAL / WAL 归档。保持单文件 WAL；必要时跳过截断，允许 WAL 增长。
- 不实现从库原子目录切换；`LoadSnapshot` 期间从库的复制应用和客户端读都会被
  `operation_mutex_` 阻塞（从库本身只读，见 §6.11），这是本期接受的行为。
- 不做快照压缩、校验和、断点续传、多从库并行快照。

## 3. 现状中的相关缺陷

这些缺陷会直接影响新方案的正确性，必须在同一次改造中处理：

1. **自死锁**：`CreateSnapshot()` 持 `operation_mutex_` 调用 `flush_memtable()`，
   后者在 `LSMtree.cpp:531` 再次锁同一把非递归 `std::mutex`。
2. **不可变 MemTable 不回收**：`switch_memtable()` 把条目追加到
   `immutable_memtables_`，但刷盘线程从不调用 `remove_immutable_memtables()`，
   导致读路径扫描所有历史 MemTable。
3. **立即删文件**：`SSTableManager::remove_sstable()`（`src/core/sstable.cpp:464`）
   在 compaction 移除表时立即 `std::filesystem::remove()`，任何在锁外持有该表的
   快照/读者都会读到已删除文件。
4. **WAL 截断丢增量**：`flush_background_task()` 在刷盘后无条件 `wal_->clear()`，
   而刷盘过程释放过锁，期间新写入可能已被截断。快照放开锁后这个窗口会变大。
5. **复制位点语义不清**：`ReplicateWALEntries()` 用 `GetEntriesFromTimestamp()`（`>`），
   快照完成后把 `replication_offset` 置 0；从库 `ReplayWALEntry()` 又用
   `storage_->Put()` 重新分配本地时间戳，主从时间戳会分叉。
6. **重复 +OK**：`HandleReplicationCommand()` 已经发了一次裸 `+OK\r\n`，
   `cmd_snapshot` 返回后 SubReactor 又发一次 RESP `+OK\r\n`。
7. **从库加载后状态不完整**：`LoadSnapshot()` 停止后台线程后不重启；
   不重置 WAL；先删数据目录再校验快照，失败会得到空库。
8. **Windows 删除失败**：`LoadSnapshot()` 删除 `data_dir` 时 WAL 的 `ofstream`
   仍打开着，Windows 上无法删除。
9. **协议解析阻塞**：从库向主库发送裸 `HEARTBEAT\r\n`，主库的 RESP Parser
   要求缓冲区以 `*` 开头，会永久卡住后续命令（包括新增的快照 ACK）。

## 4. 方案选择

### 4.1 备选方案

- **A. 硬链接快照 + 延迟删除**：临界区内建硬链接，后台发送。改动小，但依赖同卷和
  文件系统能力，Windows 上要处理 NTFS/FAT/权限差异。
- **B. 引用计数 + 延迟删除**：快照持有 `shared_ptr<SSTable>`，compaction 只从层级
  移除、不立即删文件；最后一个引用释放时删除。可移植，且顺带修复并发删文件问题。
- **C. manifest + 从库按清单拉取**：最接近生产实现，但需要 manifest 持久化、
  校验和、断点续传，改动最大。

### 4.2 选定方案

选 **B 作为正确性底座**，并采用它的一个更简版本：**快照线程直接流式读取活文件**。

理由：

- 引用计数已经保证文件在快照期间存活，因此不需要先把文件复制或硬链接到快照目录；
  快照线程可以边读活文件边发送，零额外磁盘、零拷贝。
- 不再依赖硬链接，Windows/Linux 行为一致。
- 文件生命周期只有一处规则：`SSTable` 最后一个 `shared_ptr` 析构时删文件。
- 仍保留一个可选的 `CreateSnapshot(dir)` 备份接口（硬链接优先、复制回退），
  供测试或运维使用，但复制链路不走它。

## 5. 核心不变式

1. 序列号 `ts` 全局单调递增；写操作在 `operation_mutex_` 下通过
   `sequence_num_.fetch_add(1)` 取得。
2. 快照点 `S = sequence_num_.load()` 表示：快照包含所有 `ts < S` 的写入，
   不包含任何 `ts >= S` 的写入。
3. 快照内容 = 捕获时刻已安装 SSTable 集合的 `shared_ptr` 列表
   + 所有未刷盘 Entry 的副本（active MemTable 轮转出来的条目 + 所有 immutable 条目）。
4. SSTable 文件不可变；文件只在最后一个 `shared_ptr` 析构时删除。
5. WAL 只有在“所有条目都已进入已安装 SSTable”且“`ts >= 最小 pin` 的条目不再被需要”
   时才允许截断；两个条件缺一不可。
6. 主库 `SlaveInfo::next_sequence` 与从库 `replication_offset_` 都表示
   “下一条需要发送/接收的序列号”。

## 6. 详细设计

### 6.1 SSTable 文件生命周期

`SSTable` 增加文件所有权标志：

```cpp
class SSTable {
    bool owned_ = false;           // 是否由本对象负责删除文件
public:
    void set_owned(bool v) { owned_ = v; }
    ~SSTable();                    // owned_ 时 std::filesystem::remove(file_path_, ec)
};
```

规则：

- `SSTable::Create_from_MemTable()` 创建成功后 `set_owned(true)`。
- `SSTableManager::add_sstable()` 对传入表 `set_owned(true)`。
- `SSTableManager::remove_sstable()` 只做 `erase` 和 `total_size_` 记账，**不删文件**。
- `SSTableManager::clear()` 只 `sstables_.clear()`，由析构函数负责删除。
- `SSTable::load()` 失败的对象默认 `owned_ == false`，不删可能损坏的文件。
- 删除使用 `std::error_code` 重载，失败只记录日志，不抛异常。

这样：

- 快照捕获拿到 `shared_ptr` 后，compaction 即使把表从层级移除，文件仍然存在；
- compaction 结束、快照结束，最后一个引用释放时文件自动删除；
- 不再需要单独的“延迟删除队列”。

注意：`SSTableManager::file_size()` 在删除前仍可调用；`remove_sstable` 中的
`total_size_` 记账保持在 `erase` 前完成。

### 6.2 MemTable 轮转与不可变列表

为了既能回收 immutable，又能让快照拿到一致的未刷盘数据：

```cpp
struct MemTableRotation {
    uint64_t id;                    // 单调递增的轮转 id
    std::vector<Entry> entries;
};

MemTableRotation MemTableManager::switch_memtable();
void MemTableManager::remove_immutable_memtable(uint64_t id);
```

- `switch_memtable()` 把 active 的条目快照追加为 `{id, entries}` 到
  `immutable_memtables_`，然后换一个新的 active。
- 刷盘线程的等待条件改为 `stop || 有 immutable || active.should_flush()`；
  被唤醒后按 FIFO **排空整个 immutable 列表**，每个 rotation 生成一张 L0
  SSTable，安装成功后调用 `remove_immutable_memtable(id)`。
- `flush_memtable()` 的入参改为 `MemTableRotation`，返回该 rotation 覆盖的
  最大 `ts`（供 §6.5 的刷盘水位使用）。
- immutable 列表的所有变更都在 `operation_mutex_` 下进行（`MemTableManager`
  内部的 `mutex_` 继续保护数据本身）。
- 快照捕获时复制 active 轮转条目 + 当前所有 immutable 条目。快照自己创建的
  rotation 也进入 immutable 列表，由刷盘线程按上面的规则排空；快照 dump 与后续
  L0 刷盘属于重复工作，但结果幂等（相同 key/ts 去重）。

### 6.3 快照捕获

新增 API：

```cpp
struct CapturedTable {
    int level;
    std::shared_ptr<SSTable> table;
};

struct SnapshotCapture {
    uint64_t sequence = 0;                  // S：包含 ts < S 的写入
    uint64_t wal_pin = 0;                   // WAL pin token
    std::vector<CapturedTable> tables;
    std::vector<Entry> memtable_entries;
};

std::optional<SnapshotCapture> LSMtree::BeginSnapshot();
void LSMtree::EndSnapshot(SnapshotCapture &capture);   // 释放 pin；RAII 兜底
```

`BeginSnapshot()` 在 `operation_mutex_` 下依次：

1. 检查 `state_ == RUNNING`；
2. `auto rot = memtable_manager_->switch_memtable()`；
3. 复制 `rot.entries` 和 `memtable_manager_->immutable_entries()`（按值复制）；
4. 通过新的 `SSTableManager::snapshot_tables()`（内部拿 manager 锁）复制每层表的
   `shared_ptr`，记录 `level`；
5. `S = sequence_num_.load()`；
6. `wal_pin = PinWAL(S)`；
7. 返回 capture。

整个过程不碰磁盘。复制成本是未刷盘数据量（通常不超过若干个 MemTable）；如果
immutable 积压很多，捕获会变慢，这是后续限制 immutable 数量的动机（见 §12）。

`SnapshotCapture` 只能移动、不能复制；析构函数调用 `EndSnapshot`，`EndSnapshot`
幂等（释放后把 `wal_pin` 置 0），避免异常路径漏掉 pin 或重复释放。

### 6.4 快照物化与直接流式发送

复制链路不再生成完整快照目录：

- 临时目录：`<data_dir>/snapshots/snap_<S>_<clock>/`，只放 MemTable dump 和
  `snapshot.metadata`。
- MemTable dump 写入前必须**排序并按 key 去重，保留最高 ts**（与
  `compact_tables()` 的规则一致，`Entry::operator<` 已按 key 升序、ts 降序）。
  否则同一 key 的旧版本可能排在前面，`SSTable::get()` 会返回旧值。
- 如果 `memtable_entries` 非空，用
  `SSTable::Create_from_MemTable(tmp/level0/<file_ts>.sst, entries, 0)` 写成一张
  临时 SSTable；写完后该对象析构会删除临时文件，发送期间需要额外持有引用。
- `snapshot.metadata` 内容至少包含：

  ```text
  format_version: 2
  sequence_number: <S>        # 下一条待分配序列号；快照包含 ts < S
  level_count: <max_levels>
  levelN_tables: <count>
  ```

  它作为普通 `FILE:snapshot.metadata` 发送，从库 `LoadSnapshot` 从收到的文件里
  读取 `S`，不依赖进程内状态。
- 发送顺序：
  1. `SNAPSHOT_START\r\n`
  2. 每个捕获表：`FILE:level<L>/<filename>\r\n`、大小、文件字节
     （直接读活文件，`shared_ptr` 保证文件存在）
  3. MemTable dump 文件（如果非空）
  4. `FILE:snapshot.metadata\r\n`、大小、内容
  5. `SNAPSHOT_END\r\n`
- 发送完成后删除临时目录，释放 capture（文件引用和 WAL pin）。

文件名顺序很重要：从库按文件名数值升序加载，保证 L0 的创建顺序。
新增 `LSMtree::next_file_timestamp()`（`system_clock` + 原子最大值去重），
`generate_sstable_filename()` 统一使用它。

可选备份接口：

```cpp
bool LSMtree::CreateSnapshot(const std::string &dir);
```

内部使用 `BeginSnapshot()` + 对每个捕获表优先 `create_hard_link`、失败回退
`copy_file`，再写 dump 和 metadata。仅测试/运维使用。

### 6.5 WAL pin 与截断

`WriteAheadLog` 增加：

```cpp
std::vector<WALEntry> GetEntriesFromSequence(uint64_t next_seq); // entry.timestamp >= next_seq
uint64_t last_sequence() const;   // 已追加的最大 ts（原子）
uint64_t entry_count() const;     // 当前文件中的条目数（原子）
uint64_t file_size() const;       // 已完整写入的字节数（原子）
```

并发模型改为读写分离，避免复制扫描阻塞写路径：

- `std::shared_mutex file_mutex_`：`append()` 和读方法取共享锁，`clear()` 取独占锁。
- `std::mutex append_mutex_`：串行化多个写者；写者先取 `file_mutex_` 共享锁，
  再取 `append_mutex_`。
- `append()` 完成两次 `write` 和 `flush` 后才更新 `file_size_`；
  `GetEntriesFromSequence()` 取共享锁后先快照 `end_offset = file_size()`，
  只读到 `end_offset`，因此不会读到写了一半的条目。
- 增加 `std::mutex state_mutex_` + `size_t active_readers_`：
  读方法进入时登记、退出时注销；`TryClear()` 在 `state_mutex_` 下检查
  `active_readers_ == 0`，有读者则**直接跳过**本次截断，绝不等待扫描结束。
- `clear()` 只在没有读者时取独占锁，立即完成。
- 这样复制线程扫描大 WAL 时，`Put` 仍可继续 append（只在 `append_mutex_` 上短暂排队），
  快照捕获也不会因为 WAL 扫描而长时间持锁。

`LSMtree` 增加 pin 注册表（独立 `wal_pin_mutex_`）和刷盘水位：

```cpp
std::atomic<int64_t> flushed_through_{-1};   // 已进入已安装 SSTable 的最大 ts；-1 表示还没有

uint64_t PinWAL(uint64_t seq);                    // 返回 pin token；seq 为必须保留的最小 ts
void UpdateWALPin(uint64_t pin, uint64_t seq);
void UnpinWAL(uint64_t pin);
bool TryTruncateWAL();                            // 原子地判断并截断
```

`flush_memtable()` 返回该 rotation 覆盖的最大 `ts`；刷盘线程在安装 SSTable 后：

```cpp
flushed_through_.store(std::max(flushed_through_.load(), rotation_max_ts));
TryTruncateWAL();
```

`TryTruncateWAL()` 在 `wal_pin_mutex_` 下完成“检查 + 截断”，避免 TOCTOU：

```cpp
std::lock_guard lock(wal_pin_mutex_);
const uint64_t last = wal_->last_sequence();
if (wal_->entry_count() == 0) return true;

// 条件一：WAL 里的每一条都已经落到已安装的 SSTable
if (static_cast<int64_t>(last) > flushed_through_.load()) return false;

// 条件二：没有快照/从库还需要这些条目
if (!wal_pins_.empty() && last >= MinPin()) return false;

// 有复制线程正在扫描时直接跳过，不等待
return wal_->TryClear();
```

pin 的维护：

- `BeginSnapshot()` 在锁内 `PinWAL(S)`；`EndSnapshot()` 释放。
- 从库进入 RUNNING 后，用同一个 pin 跟踪 `next_sequence`；每成功发送一批 WAL
  就 `UpdateWALPin(pin, next_sequence)`。
- 从库断开、快照失败、停止时 `UnpinWAL`。
- 没有从库时没有 pin，但截断仍要求 `last <= flushed_through_`，因此
  “刷盘过程中新写入的 WAL 条目被误删”的旧问题一并修掉。

单文件 WAL 在从库落后时会持续增长；这是本期的已知限制，后续可改为分段 WAL。

### 6.6 复制线程模型

`ReplicationManager` 调整：

```cpp
struct SlaveInfo {
    std::string address;
    uint16_t port;
    int fd = -1;
    SlaveState state = SlaveState::DISCONNECTED;
    uint64_t next_sequence = 0;      // 下一条要发送的序列号
    uint64_t wal_pin = 0;
    std::chrono::steady_clock::time_point last_heartbeat;
    std::chrono::steady_clock::time_point snapshot_deadline;
    std::mutex io_mutex;             // 保护 fd 的发送/关闭
    bool closed = false;
};
using SlavePtr = std::shared_ptr<SlaveInfo>;
```

- `slaves_` 改为 `std::vector<SlavePtr>`；`slaves_mutex_` 只保护列表和状态字段，
  **绝不持它做网络 IO**。
- 新增 `snapshot_thread_` + `std::deque<SlavePtr>` + 条件变量，单线程串行处理快照。
- 所有对 slave fd 的发送/关闭都经过 `io_mutex`，保证 worker 发送与 reactor 关闭
  不会并发操作同一个 fd。
- `SubReactor::CloseConnection()` 对复制连接调用
  `ReplicationManager::CloseSlaveConnection(fd)`，由后者在 `io_mutex` 下置
  `closed = true` 并关闭 fd。
- `SendData()` 改为 `SendAll()`：循环处理部分发送；`EWOULDBLOCK` 时用
  `poll`/`WSAPoll` 等待可写（新增 `platform.hpp` 辅助函数），带超时。

`HandleReplicationCommand("SNAPSHOT")` 的新流程：

1. 发送裸 `+OK\r\n`（一次）；
2. 找到/创建对应 `SlavePtr`，状态置 `SYNCING`；
3. 把 `SlavePtr` 放入快照队列；
4. 立即返回，不阻塞事件循环。

快照 worker 流程：

1. `auto cap = storage_->BeginSnapshot()`（短临界区，含 WAL pin）；
2. 在 `slaves_mutex_` 下把 `slave->wal_pin = cap.wal_pin`；
3. 写 MemTable dump（如有）；
4. 依次发送 `SNAPSHOT_START`、捕获表、dump、`SNAPSHOT_END`；
5. 状态置 `WAIT_ACK`，设置 `snapshot_deadline`；
6. 等待从库 `SNAPSHOT_ACK`（见 §6.7），收到后置 `RUNNING`、
   `next_sequence = cap.sequence`，把 pin 更新为 `cap.sequence`；
7. 失败/断开：清理临时目录、`UnpinWAL`、状态 `DISCONNECTED`、关闭 fd。

`MasterLoop()`：

- 只对 `RUNNING` 的 slave 发送 WAL；`SYNCING/WAIT_ACK` 不发送 WAL，也不发心跳。
- 每次发送前从 `slaves_mutex_` 取出 `SlavePtr`，释放全局锁后再做 IO。
- `WAIT_ACK` 超时（建议 30s）断开；`SYNCING` 传输期间不检查超时。
- 每成功发送一条 WAL，`next_sequence = entry.timestamp + 1`，
  `UpdateWALPin(wal_pin, next_sequence)`。

`Stop()`：先置 `running_ = false`、唤醒并 join 快照线程，再关闭所有 fd。

### 6.7 协议修正

1. **单次 +OK**：`Response` 增加 `silent` 标志（或 `CommandProcessor` 对复制命令
   返回空串）。`cmd_replica`/`cmd_snapshot`/`cmd_snapshot_ack` 设置 silent，
   SubReactor 不再发送第二个响应。裸 `+OK` 仍在入队前同步发送，保证它在快照数据
   之前到达。
2. **快照 ACK**：新增 RESP 命令 `SNAPSHOT_ACK`。从库在 `LoadSnapshot` 成功后发送
   `*1\r\n$12\r\nSNAPSHOT_ACK\r\n`；主库 handler 按 `fd_` 找到 slave，
   把 `WAIT_ACK` 置为 `RUNNING`。
3. **从库心跳改为 RESP**：`SlaveLoop` 不再发送裸 `HEARTBEAT\r\n`，
   改为 `*1\r\n$9\r\nHEARTBEAT\r\n`，避免卡住主库 Parser。
4. **主库心跳不发给 SYNCING/WAIT_ACK**，避免心跳字节混进快照文件数据。
5. **发送使用 `SendAll`**，不再假设一次 `send()` 能发完。
6. **从库握手改为缓冲解析**：新增 `ReceiveLine`/接收缓冲区，按 `\r\n` 取完整行，
   剩余字节保留给后续快照/WAL 解析；不能像现在这样把一次 `recv()` 的结果整体与
   `+OK\r\n` 比较（`ReplicationManager.cpp:438`）。`ConnectToMaster` 和
   `RequestSnapshot` 都走这套缓冲读取。

### 6.8 从库加载快照

`LoadSnapshot` 改为：

```cpp
bool LSMtree::LoadSnapshot(const std::string &snapshot_path, uint64_t *out_sequence);
```

步骤：

1. **先校验**：遍历快照目录中的 `.sst`，逐个构造 `SSTable` 并 `load()`；
   任一失败直接返回，不动现有数据目录。
2. 停止后台线程并 join。
3. `wal_->reset()`（关闭文件），避免 Windows 上删不掉 `wal.log`。
4. 在 `operation_mutex_` 下删除并重建 `data_dir`。
5. 清空 `sstable_levels_` 和 `memtable_manager_`，重建层级。
6. 按文件名数值升序复制 `.sst` 到数据目录并加载；读 `snapshot.metadata` 的
   `sequence_number` 得到 `S`，`sequence_num_.store(S)`。metadata 缺失时回退为
   `max(所有表的 metadata.timestamp) + 1` 并记录告警。
7. `wal_->reset()` 后重新打开（空 WAL），重置 `last_sequence_`/`entry_count_`。
8. 重启 flush/compaction 后台线程（`stop_background_thread_ = false`）。
9. `*out_sequence = S`；从库设置 `replication_offset_ = S`。
10. 删除临时快照目录；移除现有调试用的 `verify_snapshot` 拷贝。

`LoadSnapshot` 仍会阻塞从库读和复制应用（从库只读，没有本机写），这是本期接受的行为。

### 6.9 从库重放保留时间戳

新增：

```cpp
bool LSMtree::ApplyReplicatedEntry(const WALEntry &entry);
```

在 `operation_mutex_` 下：

- 用 `entry.timestamp` 追加 WAL（不重新分配）；
- 用 `entry.timestamp` 写 MemTable（PUT/DELETE）；
- `sequence_num_.store(max(sequence_num_.load(), entry.timestamp + 1))`；
- 需要时触发 flush。

`ReplicationManager::ReplayWALEntry()` 改为调用它，并设置
`replication_offset_ = entry.timestamp + 1`。这样主从时间戳一致，WAL 位点也一致。

### 6.10 启动清理与加载顺序

- `LSMtree` 构造时清理 `<data_dir>/snapshots/` 下的残留临时目录（快照目录不参与
  数据恢复）。
- `load_existing_sstables()` 和 `LoadSnapshot()` 都按文件名数值升序加载，
  保证 L0 表按创建顺序进入 `SSTableManager`，`get()` 从 `rbegin()` 开始扫描时
  先看到更新的表。
- `next_file_timestamp()` 保证同一时钟 tick 内生成的文件名唯一且递增。
- **序列号跨重启单调**：`load_existing_sstables()` 和 `recover_from_wal()` 更新
  `sequence_num_` 时必须用 `max(sequence_num_, entry_ts + 1)`，而不是当前的
  `max(sequence_num_, entry_ts)`（`LSMtree.cpp:140`、`:182`）。启动完成后
  `sequence_num_` 表示“下一条待分配序列号”；快照 metadata 里保存的也是这个值。
  这样主库重启后不会复用已有 ts。

### 6.11 从库只读

从库不再接受客户端写入：

- `cmd_set` / `cmd_del` / `cmd_remove` / `cmd_put` 入口先检查
  `replication_manager_ && replication_manager_->IsSlave()`，是则返回
  `-READONLY You can't write against a read only replica.`，不进入存储层。
- 复制线程写入走 `LSMtree::ApplyReplicatedEntry()`，绕过命令层，因此不受只读限制。
- `GET` / `SCAN` / `INFO` / `PING` 仍可用。
- 从库的时间戳只来自主库（快照点 + WAL 条目），不存在本地写入与主库时间戳冲突。

## 7. 锁顺序与并发规则

固定锁顺序：

```
operation_mutex_  ->  SSTableManager::mutex_  ->  SSTable::mutex_
operation_mutex_  ->  wal_pin_mutex_          (BeginSnapshot 内)
wal_pin_mutex_    ->  WriteAheadLog::state_mutex_  (TryTruncateWAL 内)
WriteAheadLog::state_mutex_ -> WriteAheadLog::file_mutex_ (TryClear 内)
slaves_mutex_     ->  (只读写状态，不嵌套 storage 锁)
io_mutex_         ->  (只做 socket IO)
```

禁止：

- 持 `operation_mutex_` 做磁盘 IO 或网络 IO；
- 持 `slaves_mutex_` 做网络 IO 或调用 storage；
- 在 `io_mutex_` 内获取 `slaves_mutex_`（先取 `SlavePtr`，释放全局锁，再锁 io）。

## 8. 失败处理与清理

- 快照捕获失败：不改变任何状态，返回错误。
- 发送失败/从库断开：删除临时 dump 目录、`UnpinWAL`、关闭 fd、状态置
  `DISCONNECTED`；从库重连后重新请求完整快照。
- 主库进程崩溃：启动时清理 `snapshots/` 残留；从库重连后重新请求快照。
- 从库加载失败：校验阶段失败不碰旧数据；提交阶段失败则记录错误并断开，
  等待下一次完整快照。
- 磁盘满/权限错误：`std::error_code` 记录，返回 false，清理临时文件。

## 9. 测试计划

1. **编译**：Linux 与 Windows（MSVC/MinGW）各构建一次。
2. **快照不阻塞写**：
   - 预置数据后启动写线程，调用 `CreateSnapshot`/`BeginSnapshot`；
   - 断言写线程在快照物化/发送期间持续成功，记录最大延迟；
   - 目标：最大延迟只与 MemTable 切换/未刷盘数据复制相关，不随 SSTable 总量增长。
3. **快照一致性**：
   - 写线程持续写 `key_i`；在 `S` 时刻捕获；
   - 捕获后继续写新 key；
   - 将快照加载到全新 `LSMtree`，断言所有 `ts < S` 的 key 存在且值正确，
     `ts >= S` 的 key 不存在。
4. **SSTable 生命周期**：
   - 捕获后强制 compaction 移除被捕获的表；
   - 断言文件仍存在；释放 capture 后断言文件被删除。
5. **WAL pin**：
   - 存在 `SYNCING` 从库时强制 flush，断言 WAL 未被截断；
   - 从库追平后再次 flush，断言 WAL 被截断。
6. **端到端复制**：
   - 主从启动，持续写入，触发从库重连/快照；
   - 断言从库最终与主库数据一致，主库写入无失败；
   - 在 Windows 上重复一次。
7. **从库重放时间戳**：断言从库恢复后 `sequence_num_` 与主库快照点一致，
   后续增量不产生重复/覆盖错误。
8. **从库只读**：向从库发送 `SET/DEL/REMOVE`，断言返回 `READONLY` 错误，
   且从库数据不被本地写修改；复制写入仍然正常。
9. **协议**：从库重连后 ACK 能到达主库；无重复 `+OK`；心跳不污染 Parser。

## 10. 实施顺序

1. `SSTable` 所有权 + `SSTableManager` 延迟删除。
2. `MemTableRotation` / immutable 回收；修复 `flush_memtable` 自死锁
   （拆成“创建 SSTable”和“安装 SSTable”两段）。
3. `BeginSnapshot`/`EndSnapshot`、`snapshot_tables()`、`next_file_timestamp()`。
4. WAL `last_sequence`/`GetEntriesFromSequence` + pin 注册表 + 条件截断。
5. `ReplicationManager` 线程模型（`SlavePtr`、`io_mutex`、快照队列、`SendAll`）。
6. 协议修正（silent 响应、`SNAPSHOT_ACK`、RESP 心跳）。
7. 从库 `LoadSnapshot` 两阶段加载、WAL 重置、线程重启、`ApplyReplicatedEntry`。
8. 启动清理、加载排序、测试。

## 11. 决策记录（实现者无需再问）

- **直接流式发送，而不是先复制/硬链接整个快照目录**：引用计数已经保证文件存活，
  这样零额外磁盘、跨平台一致；硬链接只保留在可选备份接口。
- **单快照 worker 串行处理**：实现简单、资源可控；多从库请求排队。
- **快照 ACK**：避免主库在从库还在落盘时就开始发 WAL，导致 `MasterLoop` 阻塞。
- **单文件 WAL + 条件截断**：不引入分段 WAL；从库落后时允许 WAL 增长。
- **`GetEntriesFromSequence` 用 `>=`**：把位点统一成“下一条要发送的序列号”，
  避免 0 号时间戳的边界问题。
- **从库重放保留原时间戳**：否则主从版本序会分叉，WAL 位点无法对齐。
- **WAL 截断必须同时满足“已落盘”和“无 pin”**：`TryTruncateWAL()` 在
  `wal_pin_mutex_` 下原子完成检查 + 截断，并用 `flushed_through_` 水位保证
  WAL 中没有尚未进入 SSTable 的条目。
- **刷盘线程排空整个 immutable 列表**：每个 rotation 一张 L0，安装后按 id 移除；
  快照自己产生的 rotation 也由它回收。
- **快照通过普通 `FILE:snapshot.metadata` 传递 `S`**：不依赖进程内状态；
  MemTable dump 写盘前排序去重（保留最高 ts）。
- **WAL 读写分离**：`append`/扫描取共享锁，`clear` 取独占锁；扫描按
  `file_size()` 快照的 `end_offset` 读取，避免读到半条记录，也不阻塞写。
  有复制线程正在扫描时 `TryClear()` 直接跳过本次截断，不等待，避免快照捕获
  因为 WAL 扫描而长时间持有 `operation_mutex_`。
- **序列号跨重启单调**：启动时用 `max(ts) + 1` 恢复 `sequence_num_`，
  修正当前 `max(ts)` 的复用问题。
- **从库只读**：命令层拒绝客户端写操作，复制写入走 `ApplyReplicatedEntry()`；
  从库时间戳只来自主库，不做本地/主库冲突解决。

## 12. 已知限制与后续工作

- ~~compaction 仍持 `operation_mutex_` 完成读写，期间写会被阻塞；后续可把
  compaction 的读/写阶段移到锁外，只保留元数据替换的临界区。~~
  **已解决（2026-12-13）**：`compact_level` 拆成“判定+取表快照 / 锁外合并 / 安装”
  三段。实测单次写延迟峰值从 795ms 降到约 60ms。
- ~~**新的最大写停顿来自 MemTable 轮转**：`switch_memtable()` 在 `operation_mutex_`
  内做两次整表拷贝（`scan_all` 一次、`push_back` 进 immutable 列表一次），
  32MB MemTable 实测持锁 43~47ms。~~
  **已解决（2026-12-13）**：`MemTableRotation::entries` 改为
  `shared_ptr<const std::vector<Entry>>`。轮转只物化一次，immutable 列表、刷盘线程、
  快照捕获共享同一个指针。实测：`switch_memtable` 32.7ms → 24ms（只剩一次物化），
  `oldest_immutable()` 12.8ms → 0µs；compaction 场景下的写延迟峰值 59ms → 27~31ms，
  快照场景下的写延迟峰值 2~29ms → 0.35~0.49ms。
- 仍留一处整表物化：`switch_memtable()` 在锁内 `scan_all()` 复制活跃 MemTable
  （32MB 约 24ms）。彻底去掉需要“锁内换出 skiplist、锁外再扫描”，
  即 `MemTableRotation` 持有待物化的表对象而不是条目向量。
- 快照捕获仍会把未刷盘条目拼成一份新 vector（`immutable_entries()`），
  同样的 32MB 级别开销。改成收集 `shared_ptr` 即可，但 `SnapshotCapture`
  的消费方（快照物化）需要跟着改。
- 从库 `LoadSnapshot` 仍阻塞从库读和复制应用；后续可改为“新目录加载 + 原子切换 + 重开”。
- 单文件 WAL 在从库长期落后时会持续增长；后续可做分段 WAL 和按 pin 回收。
- 快照捕获会复制所有未刷盘条目；若 immutable 积压，捕获时间会变长。后续可限制
  immutable 数量或在捕获时只复制引用/共享结构。
- `MasterLoop` 单线程串行发送所有从库；慢从库会影响其他从库的 WAL 发送节奏，
  后续可改为每从库独立发送队列/线程。
