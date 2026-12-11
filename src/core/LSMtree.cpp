
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <cmath>
#include <algorithm>
#include "core/LSMtree.hpp"

namespace core
{

    LSMtree::LSMtree(const LSMTreeConfig &config)
        : state_(LSMstate::RUNNING),
          sequence_num_(0),
          stop_background_thread_(false),
          config_(config),
          replication_manager_(nullptr)
    {
        // 初始化核心组件
        memtable_manager_ = std::make_shared<MemTableManager>(config_.memtable_max_size);
        wal_ = std::make_shared<WriteAheadLog>(config_.data_dir + "/wal.log");

        // 初始化SSTable层级
        for (int i = 0; i < config_.max_levels; ++i)
        {
            // 计算该层级的最大大小
            size_t level_max_size = config_.level_base_size * std::pow(config_.level_multiplier, i);
            sstable_levels_.push_back(std::make_shared<SSTableManager>(i, level_max_size));
        }

        // 初始化数据目录
        if (!init_data_directory())
        {
            std::cerr << "Failed to initialize data directory" << std::endl;
            state_ = LSMstate::CLOSED;
            return;
        }

        // 从WAL恢复数据
        if (!recover_from_wal())
        {
            std::cerr << "Failed to recover from WAL" << std::endl;
            state_ = LSMstate::CLOSED;
            return;
        }

        // 加载已有的SSTable
        if (!load_existing_sstables())
        {
            std::cerr << "Failed to load existing SSTables" << std::endl;
            state_ = LSMstate::CLOSED;
            return;
        }

        // 启动后台线程
        flush_thread_ = std::thread(&LSMtree::flush_background_task, this);
        compaction_thread_ = std::thread(&LSMtree::compaction_background_task, this);
    }

    LSMtree::~LSMtree()
    {
        // 停止后台线程
        stop_background_thread_ = true;
        flush_cv_.notify_one();
        compaction_cv_.notify_one();

        if (flush_thread_.joinable())
        {
            flush_thread_.join();
        }
        if (compaction_thread_.joinable())
        {
            compaction_thread_.join();
        }

        // 从WAL中恢复所有日志条目
        recover_from_wal();

        // 刷盘所有MemTable并生成新的SSTable（已停止后台线程，由本线程排空）
        {
            std::lock_guard<std::mutex> lock(operation_mutex_);
            memtable_manager_->switch_memtable();
        }
        drain_immutable_memtables();

        // 关闭
        close();
    }

    bool LSMtree::init_data_directory()
    {
        try
        {
            std::filesystem::create_directories(config_.data_dir);
            for (int i = 0; i < config_.max_levels; ++i)
            {
                std::filesystem::create_directories(config_.data_dir + "/level" + std::to_string(i));
            }

            // 快照临时目录不参与数据恢复：启动时清理残留（进程崩溃留下的）
            std::error_code ec;
            std::filesystem::remove_all(config_.data_dir + "/snapshots", ec);
            std::filesystem::create_directories(config_.data_dir + "/snapshots", ec);

            return true;
        }
        catch (const std::exception &e)
        {
            std::cerr << "Error creating data directory: " << e.what() << std::endl;
            return false;
        }
    }

    bool LSMtree::load_existing_sstables()
    {
        try
        {
            // std::cerr << "[LSMtree] Loading existing SSTables from data directory: " << config_.data_dir << std::endl;
            // 遍历所有层级目录
            for (int i = 0; i < config_.max_levels; ++i)
            {
                std::string level_dir = config_.data_dir + "/level" + std::to_string(i);
                // std::cerr << "[LSMtree] Checking level directory: " << level_dir << std::endl;

                // 检查目录是否存在
                if (!std::filesystem::exists(level_dir))
                {
                    // std::cerr << "[LSMtree] Level directory does not exist: " << level_dir << std::endl;
                    continue;
                }

                // 遍历目录中的所有SSTable文件
                // 按文件名（数值）升序加载，保证 L0 的创建顺序；
                // get() 从 rbegin() 扫描时才能先看到更新的表。
                std::vector<std::filesystem::path> sst_paths;
                for (const auto &entry : std::filesystem::directory_iterator(level_dir))
                {
                    if (entry.path().extension() == ".sst")
                    {
                        sst_paths.push_back(entry.path());
                    }
                }
                std::sort(sst_paths.begin(), sst_paths.end(),
                          [](const std::filesystem::path &a, const std::filesystem::path &b)
                          {
                              auto to_num = [](const std::filesystem::path &p) -> uint64_t
                              {
                                  try
                                  {
                                      return std::stoull(p.stem().string());
                                  }
                                  catch (const std::exception &)
                                  {
                                      return 0;
                                  }
                              };
                              return to_num(a) < to_num(b);
                          });

                for (const auto &path : sst_paths)
                {
                    auto sstable = std::make_shared<SSTable>(path.string());
                    if (sstable->load())
                    {
                        sstable_levels_[i]->add_sstable(sstable);

                        // 序列号必须严格大于已有时间戳：max(seq, ts + 1)
                        // 否则重启后会复用已有 ts，产生版本序冲突
                        if (sstable->metadata().timestamp + 1 > sequence_num_.load())
                        {
                            sequence_num_.store(sstable->metadata().timestamp + 1);
                        }
                    }
                }
            }
            return true;
        }
        catch (const std::exception &e)
        {
            std::cerr << "Error loading existing SSTables: " << e.what() << std::endl;
            return false;
        }
    }

    bool LSMtree::recover_from_wal()
    {
        // 从WAL恢复数据
        auto entries = wal_->recover();

        // 应用所有WAL条目到MemTable
        for (const auto &entry : entries)
        {
            uint64_t timestamp = entry.timestamp;

            if (entry.type == WALEntry::Type::PUT)
            {
                memtable_manager_->Put(entry.key, entry.value, timestamp);
            }
            else if (entry.type == WALEntry::Type::DELETE)
            {
                memtable_manager_->Remove(entry.key, timestamp);
            }

            // 更新序列号：必须严格大于已有时间戳
            if (timestamp + 1 > sequence_num_.load())
            {
                sequence_num_.store(timestamp + 1);
            }
        }

        // 清空WAL
        wal_->clear();

        return true;
    }

    bool LSMtree::open()
    {
        if (state_ == LSMstate::CLOSED)
        {
            state_ = LSMstate::RUNNING;

            // 重新启动后台线程
            stop_background_thread_ = false;
            flush_thread_ = std::thread(&LSMtree::flush_background_task, this);
            compaction_thread_ = std::thread(&LSMtree::compaction_background_task, this);

            return true;
        }
        return false;
    }

    bool LSMtree::close()
    {
        if (state_ != LSMstate::CLOSED)
        {
            state_ = LSMstate::CLOSING;

            // 等待后台线程完成
            stop_background_thread_ = true;
            flush_cv_.notify_one();
            compaction_cv_.notify_one();

            if (flush_thread_.joinable())
            {
                flush_thread_.join();
            }
            if (compaction_thread_.joinable())
            {
                compaction_thread_.join();
            }

            // 刷盘所有MemTable
            {
                std::lock_guard<std::mutex> lock(operation_mutex_);
                if (memtable_manager_->should_flush())
                {
                    memtable_manager_->switch_memtable();
                }
            }
            drain_immutable_memtables();

            // 刷新WAL
            if (config_.enable_wal)
            {
                wal_->flush();
            }

            // 执行最终压缩
            for (int i = 0; i < config_.max_levels; ++i)
            {
                compact_level(i);
            }

            state_ = LSMstate::CLOSED;
            return true;
        }
        return false;
    }

    bool LSMtree::Put(const std::string &key, const std::string &value)
    {
        std::lock_guard<std::mutex> lock(operation_mutex_);

        if (state_ != LSMstate::RUNNING)
        {
            return false;
        }

        // 生成时间戳
        uint64_t timestamp = sequence_num_.fetch_add(1);
        // std::cerr << "LSMtree::Put key: " << key << ", value: " << value << ", timestamp: " << timestamp << std::endl;

        // 写入WAL
        if (config_.enable_wal)
        {
            if (!wal_->append_put(key, value, timestamp))
            {
                return false;
            }
            // 移除每次写操作后的flush，只在必要时（如MemTable切换）进行flush
            // wal_->flush();
        }

        // 写入MemTable
        if (!memtable_manager_->Put(key, value, timestamp))
        {
            return false;
        }

        // 检查是否需要刷盘
        if (memtable_manager_->should_flush())
        {
            // std::cerr << "LSMtree::Put Trigger flush from Put operation" << std::endl;
            flush_cv_.notify_one();
        }

        return true;
    }

    bool LSMtree::Remove(const std::string &key)
    {
        std::lock_guard<std::mutex> lock(operation_mutex_);

        if (state_ != LSMstate::RUNNING)
        {
            return false;
        }

        // 生成时间戳
        uint64_t timestamp = sequence_num_.fetch_add(1);

        // 写入WAL
        if (config_.enable_wal)
        {
            if (!wal_->append_delete(key, timestamp))
            {
                return false;
            }
            wal_->flush();
        }

        // 写入MemTable（墓碑标记）
        if (!memtable_manager_->Remove(key, timestamp))
        {
            return false;
        }

        // 检查是否需要刷盘
        if (memtable_manager_->should_flush())
        {
            flush_cv_.notify_one();
        }

        return true;
    }

    std::optional<std::string> LSMtree::Get(const std::string &key)
    {
        std::lock_guard<std::mutex> lock(operation_mutex_);

        if (state_ != LSMstate::RUNNING)
        {
            std::cerr << "LSMtree::Get failed, LSMtree not running" << std::endl;
            return std::nullopt;
        }

        // 1. 首先检查MemTable
        auto result = memtable_manager_->Get(key);
        if (result.has_value())
        {
            return result;
        }
        
        // 2. 检查MemTable中是否有删除标记
        if (memtable_manager_->IsDeleted(key))
        {
            // 如果键在MemTable中被删除了，直接返回空
            return std::nullopt;
        }
        
        // 3. 检查各级SSTable，从L0到Ln
        for (const auto &level : sstable_levels_)
        {
            result = level->get(key);
            if (result.has_value())
            {
                return result;
            }
        }

        return std::nullopt;
    }

    std::vector<std::pair<std::string, std::string>> LSMtree::Scan(const std::string &start_key, const std::string &end_key)
    {
        std::lock_guard<std::mutex> lock(operation_mutex_);

        if (state_ != LSMstate::RUNNING)
        {
            return {};
        }

        // 收集所有可能的条目（包括删除标记）
        std::vector<Entry> all_entries;

        // 1. 从各级SSTable获取所有条目（包括删除标记）
        for (const auto &level : sstable_levels_)
        {
            auto level_entries = level->scan(start_key, end_key);
            all_entries.insert(all_entries.end(), level_entries.begin(), level_entries.end());
        }

        // 2. 从MemTable获取所有条目（包括删除标记）
        auto memtable_entries = memtable_manager_->scan(start_key, end_key);
        all_entries.insert(all_entries.end(), memtable_entries.begin(), memtable_entries.end());

        // 3. 按键和时间戳排序，去重（保留最新的版本）
        if (!all_entries.empty())
        {
            // 排序
            std::sort(all_entries.begin(), all_entries.end());
            
            // 去重
            auto last = std::unique(all_entries.begin(), all_entries.end(), [](const Entry &a, const Entry &b) {
                return a.key == b.key;
            });
            all_entries.erase(last, all_entries.end());
        }

        // 4. 过滤掉已删除的条目
        std::vector<std::pair<std::string, std::string>> result;
        for (const auto &entry : all_entries)
        {
            if (!entry.is_deleted)
            {
                result.emplace_back(entry.key, entry.value);
            }
        }

        return result;
    }

    void LSMtree::flush_background_task()
    {
        while (!stop_background_thread_)
        {
            std::unique_lock<std::mutex> lock(operation_mutex_);

            // 等待需要刷盘的条件：有 immutable 待排空，或 active 已达到阈值
            flush_cv_.wait_for(lock, std::chrono::seconds(5), [this]()
                               { return stop_background_thread_ ||
                                        memtable_manager_->has_immutable() ||
                                        memtable_manager_->should_flush(); });

            if (stop_background_thread_)
            {
                break;
            }

            if (memtable_manager_->should_flush())
            {
                memtable_manager_->switch_memtable();
            }

            // 释放锁后再做磁盘 IO：建表在锁外，安装只占极短的临界区
            lock.unlock();

            drain_immutable_memtables();

            // 通知压缩线程
            compaction_cv_.notify_one();
        }
    }

    void LSMtree::compaction_background_task()
    {
        while (!stop_background_thread_)
        {
            std::unique_lock<std::mutex> lock(operation_mutex_);

            // 等待需要压缩的条件
            compaction_cv_.wait(lock, [this]()
                                { return stop_background_thread_ ||
                                         sstable_levels_[0]->sstable_count() >= config_.level0_max_tables ||
                                         std::any_of(sstable_levels_.begin(), sstable_levels_.end(),
                                                     [](const auto &level)
                                                     { return level->should_compact(); }); });

            if (stop_background_thread_)
            {
                break;
            }

            // 释放锁，允许其他操作继续
            lock.unlock();

            // 执行压缩
            bool level0_compacted = false;
            for (int i = 0; i < config_.max_levels; ++i)
            {
                if (i == 0 && sstable_levels_[0]->sstable_count() >= config_.level0_max_tables)
                {
                    compact_level(i);
                    level0_compacted = true;
                    break; // Level 0 压缩优先级最高，处理后直接退出
                }
                else if (i > 0 && sstable_levels_[i]->should_compact())
                {
                    compact_level(i);
                    // 不要break，继续检查其他层级是否需要压缩
                }
            }

            // 如果没有处理Level 0，检查是否有其他层级需要压缩
            if (!level0_compacted)
            {
                for (int i = 1; i < config_.max_levels; ++i)
                {
                    if (sstable_levels_[i]->should_compact())
                    {
                        compact_level(i);
                        // 只处理一个非Level 0层级，避免过度压缩
                        break;
                    }
                }
            }
        }
    }

    bool LSMtree::flush_memtable(const MemTableRotation &rotation, uint64_t *out_max_ts)
    {
        // 第一段：无锁创建 SSTable（磁盘 IO 不持 operation_mutex_）
        uint64_t max_ts = 0;
        for (const auto &entry : rotation.entries)
        {
            if (entry.timestamp > max_ts)
            {
                max_ts = entry.timestamp;
            }
        }

        std::shared_ptr<SSTable> sstable;
        if (!rotation.entries.empty())
        {
            std::string file_path = generate_sstable_filename(0, next_file_timestamp());
            sstable = SSTable::Create_from_MemTable(file_path, rotation.entries, 0);
            if (!sstable)
            {
                std::cerr << "LSMtree::flush_memtable: Failed to create SSTable" << std::endl;
                return false;
            }
        }

        // 第二段：短临界区内安装 SSTable 并回收该 rotation
        {
            std::lock_guard<std::mutex> lock(operation_mutex_);
            if (sstable)
            {
                sstable_levels_[0]->add_sstable(sstable);
            }
            memtable_manager_->remove_immutable_memtable(rotation.id);
        }

        // 推进刷盘水位后再尝试条件截断
        if (!rotation.entries.empty())
        {
            int64_t prev = flushed_through_.load();
            while (static_cast<int64_t>(max_ts) > prev &&
                   !flushed_through_.compare_exchange_weak(prev, static_cast<int64_t>(max_ts)))
            {
            }
        }
        TryTruncateWAL();

        if (out_max_ts)
        {
            *out_max_ts = max_ts;
        }
        return true;
    }

    void LSMtree::drain_immutable_memtables()
    {
        while (true)
        {
            std::optional<MemTableRotation> rotation;
            {
                std::lock_guard<std::mutex> lock(operation_mutex_);
                rotation = memtable_manager_->oldest_immutable();
            }
            if (!rotation.has_value())
            {
                break;
            }

            if (!flush_memtable(*rotation))
            {
                std::cerr << "LSMtree::drain_immutable_memtables: failed on rotation id="
                          << rotation->id << std::endl;
                break;
            }
        }
    }

    uint64_t LSMtree::PinWAL(uint64_t seq)
    {
        std::lock_guard<std::mutex> lock(wal_pin_mutex_);
        uint64_t pin = next_pin_id_++;
        wal_pins_[pin] = seq;
        return pin;
    }

    void LSMtree::UpdateWALPin(uint64_t pin, uint64_t seq)
    {
        std::lock_guard<std::mutex> lock(wal_pin_mutex_);
        auto it = wal_pins_.find(pin);
        if (it != wal_pins_.end())
        {
            it->second = seq;
        }
    }

    void LSMtree::UnpinWAL(uint64_t pin)
    {
        std::lock_guard<std::mutex> lock(wal_pin_mutex_);
        wal_pins_.erase(pin);
    }

    bool LSMtree::TryTruncateWAL()
    {
        // 检查与截断在同一把锁下完成，避免 TOCTOU
        std::lock_guard<std::mutex> lock(wal_pin_mutex_);

        const uint64_t last = wal_->last_sequence();
        if (wal_->entry_count() == 0)
        {
            return true;
        }

        // 条件一：WAL 中的每一条都已经落到已安装的 SSTable
        if (static_cast<int64_t>(last) > flushed_through_.load())
        {
            return false;
        }

        // 条件二：没有快照/从库还需要这些条目
        if (!wal_pins_.empty())
        {
            uint64_t min_pin = UINT64_MAX;
            for (const auto &kv : wal_pins_)
            {
                min_pin = std::min(min_pin, kv.second);
            }
            if (last >= min_pin)
            {
                return false;
            }
        }

        // 有复制线程正在扫描时直接跳过本次截断，不等待
        return wal_->TryClear();
    }

    bool LSMtree::compact_level(int level)
    {
        std::lock_guard<std::mutex> lock(operation_mutex_);

        if (level >= config_.max_levels - 1)
        {
            return true;
        }

        auto current_level = sstable_levels_[level];
        auto next_level = sstable_levels_[level + 1];

        // 检查是否需要压缩
        if (level == 0)
        {
            if (current_level->sstable_count() < config_.level0_max_tables)
            {
                return true;
            }
        }
        else
        {
            if (!current_level->should_compact())
            {
                return true;
            }
        }

        // 获取需要压缩的表
        // 简化实现：压缩整个层级。
        // 用 snapshot_tables() 取拷贝，避免持有内部 vector 的引用被并发修改。
        auto sstables_to_compact = current_level->snapshot_tables();
        if (sstables_to_compact.empty())
        {
            return true;
        }

        // 执行压缩
        auto compacted_tables = compact_tables(sstables_to_compact, level + 1);

        // 删除旧表
        for (const auto &sstable : sstables_to_compact)
        {
            current_level->remove_sstable(sstable);
        }

        // 添加新表到下一层级
        for (const auto &sstable : compacted_tables)
        {
            next_level->add_sstable(sstable);
            std::cerr << "LSMtree::compact_level: Added SSTable to Level " << level + 1 << ", current count: "
                      << next_level->sstable_count() << std::endl;
        }

        return true;
    }

    std::vector<std::shared_ptr<SSTable>> LSMtree::compact_tables(const std::vector<std::shared_ptr<SSTable>> &input_tables, int target_level)
    {
        std::vector<std::shared_ptr<SSTable>> result;

        // 收集所有条目
        std::vector<Entry> all_entries;

        // 从每个SSTable读取条目（包括删除标记）
        for (const auto &sstable : input_tables)
        {
            auto entries = sstable->scan("", "", true);
            all_entries.insert(all_entries.end(), entries.begin(), entries.end());
        }

        // 排序并去重（保留最新版本）
        if (!all_entries.empty())
        {
            std::sort(all_entries.begin(), all_entries.end());

            auto last = std::unique(all_entries.begin(), all_entries.end(), [](const Entry &a, const Entry &b)
                                    { return a.key == b.key; });
            all_entries.erase(last, all_entries.end());

            // 按SSTable大小限制分割条目
            size_t current_size = 0;
            std::vector<Entry> current_entries;

            for (const auto &entry : all_entries)
            {
                size_t entry_size = entry.key.size() + entry.value.size() + sizeof(uint64_t) + sizeof(bool);

                if (current_size + entry_size > config_.sstable_size_limit && !current_entries.empty())
                {
                    // 生成SSTable
                    std::string file_path = generate_sstable_filename(target_level, next_file_timestamp());
                    auto sstable = SSTable::Create_from_MemTable(file_path, current_entries, target_level);
                    if (sstable)
                    {
                        result.push_back(sstable);
                    }

                    // 重置当前条目
                    current_entries.clear();
                    current_size = 0;
                }

                current_entries.push_back(entry);
                current_size += entry_size;
            }

            // 处理最后一批条目
            if (!current_entries.empty())
            {
                std::string file_path = generate_sstable_filename(target_level, next_file_timestamp());
                auto sstable = SSTable::Create_from_MemTable(file_path, current_entries, target_level);
                if (sstable)
                {
                    result.push_back(sstable);
                }
            }
        }

        return result;
    }

    std::string LSMtree::generate_sstable_filename(int level, uint64_t timestamp)
    {
        std::ostringstream oss;
        oss << config_.data_dir << "/level" << level << "/" << timestamp << ".sst";
        return oss.str();
    }

    uint64_t LSMtree::next_file_timestamp()
    {
        auto now = static_cast<uint64_t>(
            std::chrono::system_clock::now().time_since_epoch().count());
        uint64_t prev = last_file_ts_.load();
        while (true)
        {
            uint64_t next = now > prev ? now : prev + 1;
            if (last_file_ts_.compare_exchange_weak(prev, next))
            {
                return next;
            }
        }
    }

    void LSMtree::trigger_flush()
    {
        flush_cv_.notify_one();
    }

    void LSMtree::trigger_compaction()
    {
        compaction_cv_.notify_one();
    }

    LSMtree::Statistics LSMtree::get_statistics() const
    {
        Statistics stats;

        stats.memtable_size = memtable_manager_->active_memtable_size();
        stats.memtable_entries = memtable_manager_->size();
        stats.immutable_memtables = memtable_manager_->immutable_memtable_count();
        stats.sequence_number = sequence_num_.load();

        for (const auto &level : sstable_levels_)
        {
            stats.level_sizes.push_back(level->total_size());
            stats.level_tables.push_back(level->sstable_count());
        }

        return stats;
    }

    // ---- SnapshotCapture: move-only，析构自动释放 pin ----

    SnapshotCapture::SnapshotCapture(SnapshotCapture &&other) noexcept
        : sequence(other.sequence),
          wal_pin(other.wal_pin),
          tables(std::move(other.tables)),
          memtable_entries(std::move(other.memtable_entries)),
          owner(other.owner)
    {
        other.wal_pin = 0;
        other.owner = nullptr;
    }

    SnapshotCapture &SnapshotCapture::operator=(SnapshotCapture &&other) noexcept
    {
        if (this == &other)
        {
            return *this;
        }
        // 先释放自己已持有的 pin，避免覆盖后泄漏
        if (owner != nullptr)
        {
            owner->EndSnapshot(*this);
        }
        sequence = other.sequence;
        wal_pin = other.wal_pin;
        tables = std::move(other.tables);
        memtable_entries = std::move(other.memtable_entries);
        owner = other.owner;
        other.wal_pin = 0;
        other.owner = nullptr;
        return *this;
    }

    SnapshotCapture::~SnapshotCapture()
    {
        if (owner != nullptr)
        {
            owner->EndSnapshot(*this);
        }
    }

    std::optional<SnapshotCapture> LSMtree::BeginSnapshot()
    {
        std::lock_guard<std::mutex> lock(operation_mutex_);

        if (state_ != LSMstate::RUNNING)
        {
            return std::nullopt;
        }

        SnapshotCapture capture;

        // 先取旧 immutable 的条目，再轮转 active，
        // 这样同一个 rotation 不会被复制两次
        capture.memtable_entries = memtable_manager_->immutable_entries();

        auto rotation = memtable_manager_->switch_memtable();
        capture.memtable_entries.insert(capture.memtable_entries.end(),
                                        rotation.entries.begin(), rotation.entries.end());

        // 复制 SSTable 的 shared_ptr：文件在最后一个引用释放前不会消失
        capture.tables.reserve(16);
        for (int level = 0; level < config_.max_levels; ++level)
        {
            for (const auto &table : sstable_levels_[level]->snapshot_tables())
            {
                capture.tables.push_back(CapturedTable{level, table});
            }
        }

        capture.sequence = sequence_num_.load();
        capture.wal_pin = PinWAL(capture.sequence);
        capture.owner = this;

        return capture;
    }

    void LSMtree::EndSnapshot(SnapshotCapture &capture)
    {
        if (capture.wal_pin != 0)
        {
            UnpinWAL(capture.wal_pin);
            capture.wal_pin = 0;
        }
        capture.tables.clear();
        capture.memtable_entries.clear();
        capture.owner = nullptr;
    }

    bool LSMtree::WriteSnapshotMetadata(const std::string &dir, uint64_t sequence)
    {
        std::ofstream metadata_file(dir + "/snapshot.metadata");
        if (!metadata_file.is_open())
        {
            std::cerr << "[Snapshot] Failed to create metadata file in " << dir << std::endl;
            return false;
        }

        // sequence_number 表示"下一条待分配序列号"：快照包含 ts < 它的所有写入
        metadata_file << "format_version: 2" << std::endl;
        metadata_file << "sequence_number: " << sequence << std::endl;
        metadata_file << "timestamp: "
                      << std::chrono::system_clock::now().time_since_epoch().count() << std::endl;
        metadata_file << "level_count: " << config_.max_levels << std::endl;

        // 逐层统计快照目录里的实际文件数（不是内存状态，供从库对齐）
        for (int i = 0; i < config_.max_levels; ++i)
        {
            const std::string level_dir = dir + "/level" + std::to_string(i);
            size_t count = 0;
            std::error_code ec;
            if (std::filesystem::exists(level_dir, ec))
            {
                for (const auto &entry : std::filesystem::directory_iterator(level_dir, ec))
                {
                    if (entry.path().extension() == ".sst")
                    {
                        ++count;
                    }
                }
            }
            metadata_file << "level" << i << "_tables: " << count << std::endl;
        }

        metadata_file.close();
        return true;
    }

    bool LSMtree::WriteMemTableDump(const std::string &dir, const std::vector<Entry> &entries)
    {
        if (entries.empty())
        {
            return true;
        }

        // 必须按 key 去重并保留最高 ts，否则同一 key 的旧版本可能排在前面，
        // SSTable::get() 会返回旧值
        std::vector<Entry> sorted = entries;
        std::sort(sorted.begin(), sorted.end());
        auto last = std::unique(sorted.begin(), sorted.end(),
                                [](const Entry &a, const Entry &b) { return a.key == b.key; });
        sorted.erase(last, sorted.end());

        std::error_code ec;
        std::filesystem::create_directories(dir + "/level0", ec);

        const std::string path = dir + "/level0/snapshot_mem_" +
                                 std::to_string(next_file_timestamp()) + ".sst";
        auto dump = SSTable::Create_from_MemTable(path, sorted, 0);
        if (!dump)
        {
            std::cerr << "[Snapshot] Failed to write memtable dump to " << path << std::endl;
            return false;
        }
        // 文件必须留在快照目录，不能随对象析构被删掉
        dump->set_owned(false);
        return true;
    }

    bool LSMtree::ReadSnapshotSequence(const std::string &dir, uint64_t *out_sequence)
    {
        std::ifstream metadata_file(dir + "/snapshot.metadata");
        if (!metadata_file.is_open())
        {
            return false;
        }

        const std::string prefix = "sequence_number: ";
        std::string line;
        while (std::getline(metadata_file, line))
        {
            if (line.rfind(prefix, 0) == 0)
            {
                try
                {
                    *out_sequence = std::stoull(line.substr(prefix.size()));
                }
                catch (const std::exception &)
                {
                    return false;
                }
                return true;
            }
        }
        return false;
    }

    bool LSMtree::CreateSnapshot(const std::string &snapshot_path)
    {
        // 备份接口：捕获后把表复制/硬链接到目标目录（复制链路不用它，直接流式发送）
        auto capture = BeginSnapshot();
        if (!capture.has_value())
        {
            std::cerr << "[Snapshot] Failed to create snapshot: LSMtree not running" << std::endl;
            return false;
        }

        try
        {
            std::error_code ec;
            std::filesystem::create_directories(snapshot_path, ec);
            for (int i = 0; i < config_.max_levels; ++i)
            {
                std::filesystem::create_directories(snapshot_path + "/level" + std::to_string(i), ec);
            }

            for (const auto &captured : capture->tables)
            {
                const std::string src_path = captured.table->file_path();
                const std::string dst_path = snapshot_path + "/level" + std::to_string(captured.level) +
                                              "/" + std::filesystem::path(src_path).filename().string();

                ec.clear();
                std::filesystem::create_hard_link(src_path, dst_path, ec);
                if (ec)
                {
                    ec.clear();
                    std::filesystem::copy_file(src_path, dst_path,
                                               std::filesystem::copy_options::overwrite_existing, ec);
                    if (ec)
                    {
                        std::cerr << "[Snapshot] Failed to copy file " << src_path << ": "
                                  << ec.message() << std::endl;
                        std::error_code ignore;
                        std::filesystem::remove_all(snapshot_path, ignore);
                        return false;
                    }
                }
            }

            if (!WriteMemTableDump(snapshot_path, capture->memtable_entries) ||
                !WriteSnapshotMetadata(snapshot_path, capture->sequence))
            {
                std::error_code ignore;
                std::filesystem::remove_all(snapshot_path, ignore);
                return false;
            }

            std::cerr << "[Snapshot] Snapshot created successfully at " << snapshot_path << std::endl;
            return true;
        }
        catch (const std::exception &e)
        {
            std::cerr << "[Snapshot] Failed to create snapshot: " << e.what() << std::endl;
            std::error_code ignore;
            std::filesystem::remove_all(snapshot_path, ignore);
            return false;
        }
    }

    bool LSMtree::LoadSnapshot(const std::string &snapshot_path)
    {
        std::cerr << "Loading snapshot from " << snapshot_path << std::endl;
        // std::cerr << "[Snapshot] Step 1: Checking snapshot directory existence" << std::endl;

        // 检查快照目录是否存在
        if (!std::filesystem::exists(snapshot_path))
        {
            std::cerr << "[Snapshot] Snapshot directory does not exist: " << snapshot_path << std::endl;
            return false;
        }

        // std::cerr << "[Snapshot] Step 2: Stopping background threads" << std::endl;
        // 1. 停止后台线程
        stop_background_thread_ = true;
        flush_cv_.notify_one();
        compaction_cv_.notify_one();

        if (flush_thread_.joinable())
        {
            // std::cerr << "[Snapshot] Waiting for flush thread to join" << std::endl;
            flush_thread_.join();
            // std::cerr << "[Snapshot] Flush thread joined" << std::endl;
        }
        if (compaction_thread_.joinable())
        {
            // std::cerr << "[Snapshot] Waiting for compaction thread to join" << std::endl;
            compaction_thread_.join();
            // std::cerr << "[Snapshot] Compaction thread joined" << std::endl;
        }

        std::lock_guard<std::mutex> lock(operation_mutex_);

        // std::cerr << "[Snapshot] Step 3: Cleaning up data directory" << std::endl;
        // 2. 完全清理数据目录并重建目录结构
        try
        {
            if (std::filesystem::exists(config_.data_dir))
            {
                // std::cerr << "[Snapshot] Removing existing data directory: " << config_.data_dir << std::endl;
                std::filesystem::remove_all(config_.data_dir);
                // std::cerr << "[Snapshot] Data directory removed" << std::endl;
            }
            std::cerr << "[Snapshot] Creating new data directory: " << config_.data_dir << std::endl;
            std::filesystem::create_directories(config_.data_dir);
            std::cerr << "[Snapshot] Data directory created" << std::endl;

            // 重新创建层级目录
            for (int i = 0; i < config_.max_levels; ++i)
            {
                std::string level_dir = config_.data_dir + "/level" + std::to_string(i);
                // std::cerr << "[Snapshot] Creating level directory: " << level_dir << std::endl;
                std::filesystem::create_directories(level_dir);
                // std::cerr << "[Snapshot] Level directory created: " << level_dir << std::endl;
            }
        }
        catch (const std::exception &e)
        {
            std::cerr << "[Snapshot] Failed to clean up data directory: " << e.what() << std::endl;
            return false;
        }

        // std::cerr << "[Snapshot] Step 4: Clearing current state" << std::endl;
        // 3. 清空当前状态
        memtable_manager_ = std::make_shared<MemTableManager>(config_.memtable_max_size);
        sstable_levels_.clear();
        sequence_num_.store(0);

        // std::cerr << "[Snapshot] Step 5: Reinitializing SSTable levels" << std::endl;
        // 重新初始化SSTable层级
        for (int i = 0; i < config_.max_levels; ++i)
        {
            size_t level_max_size = config_.level_base_size * std::pow(config_.level_multiplier, i);
            sstable_levels_.push_back(std::make_shared<SSTableManager>(i, level_max_size));
        }

        // std::cerr << "[Snapshot] Step 6: Loading SSTable files from snapshot" << std::endl;
        // 4. 加载快照中的SSTable文件
        for (int i = 0; i < config_.max_levels; ++i)
        {
            std::string level_dir = snapshot_path + "/level" + std::to_string(i);
            if (std::filesystem::exists(level_dir))
            {
                std::cerr << "[Snapshot] Checking level directory in snapshot: " << level_dir << std::endl;
                int file_count = 0;
                for (const auto &entry : std::filesystem::directory_iterator(level_dir))
                {
                    if (entry.path().extension() == ".sst")
                    {
                        file_count++;
                        std::cerr << "[Snapshot] Found SST file in snapshot: " << entry.path().string() << std::endl;
                        // 复制文件到数据目录
                        std::string src_path = entry.path().string();
                        std::string dst_path = config_.data_dir + "/level" + std::to_string(i) + "/" + entry.path().filename().string();
                        std::cerr << "[Snapshot] Copying file from " << src_path << " to " << dst_path << std::endl;
                        std::filesystem::copy_file(src_path, dst_path, std::filesystem::copy_options::overwrite_existing);
                        std::cerr << "[Snapshot] File copied successfully" << std::endl;

                        // 加载SSTable
                        auto sstable = std::make_shared<SSTable>(dst_path);
                        if (sstable->load())
                        {
                            std::cerr << "[Snapshot] SSTable loaded successfully: " << dst_path << std::endl;
                            sstable_levels_[i]->add_sstable(sstable);

                            // 更新序列号
                            if (sstable->metadata().timestamp > sequence_num_)
                            {
                                sequence_num_ = sstable->metadata().timestamp;
                            }
                        }
                        else
                        {
                            std::cerr << "[Snapshot] Failed to load SSTable: " << dst_path << std::endl;
                        }
                    }
                }
                std::cerr << "[Snapshot] Found " << file_count << " SST files in level " << i << " of snapshot" << std::endl;
            }
            else
            {
                std::cerr << "[Snapshot] Level directory does not exist in snapshot: " << level_dir << std::endl;
            }
        }

        // std::cerr << "[Snapshot] Step 7: Reading snapshot metadata" << std::endl;
        // 5. 读取快照元数据
        std::string metadata_path = snapshot_path + "/snapshot.metadata";
        if (std::filesystem::exists(metadata_path))
        {
            std::cerr << "[Snapshot] Reading metadata from: " << metadata_path << std::endl;
            std::ifstream metadata_file(metadata_path);
            if (metadata_file.is_open())
            {
                std::string line;
                while (std::getline(metadata_file, line))
                {
                    if (line.substr(0, 16) == "sequence_number: ")
                    {
                        uint64_t seq_num = std::stoull(line.substr(16));
                        if (seq_num > sequence_num_)
                        {
                            sequence_num_ = seq_num;
                        }
                    }
                }
                metadata_file.close();
                std::cerr << "[Snapshot] Metadata read successfully" << std::endl;
            }
            else
            {
                std::cerr << "[Snapshot] Failed to open metadata file: " << metadata_path << std::endl;
            }
        }
        else
        {
            std::cerr << "[Snapshot] Metadata file does not exist: " << metadata_path << std::endl;
        }

        // std::cerr << "[Snapshot] Step 8: Resetting WAL" << std::endl;
        // 6. 重置WAL
        wal_ = std::make_shared<WriteAheadLog>(config_.data_dir + "/wal.log");
        std::cerr << "[Snapshot] WAL reset successfully" << std::endl;

        // std::cerr << "[Snapshot] Step 9: Restarting background threads" << std::endl;
        // 7. 重新启动后台线程
        stop_background_thread_ = false;
        flush_thread_ = std::thread(&LSMtree::flush_background_task, this);
        compaction_thread_ = std::thread(&LSMtree::compaction_background_task, this);
        std::cerr << "[Snapshot] Background threads restarted" << std::endl;

        std::cerr << "[Snapshot] Snapshot loaded successfully from " << snapshot_path << std::endl;
        return true;
    }

    bool LSMtree::LoadSnapshot(const std::string &snapshot_path, uint64_t *out_sequence)
    {
        // 临时实现：Task 10 会替换为两阶段加载（先校验、再切换）并返回快照点
        const bool ok = LoadSnapshot(snapshot_path);
        if (ok && out_sequence != nullptr)
        {
            *out_sequence = next_sequence();
        }
        return ok;
    }

    void LSMtree::SetReplicationManager(const std::shared_ptr<ReplicationManager> &replication_manager)
    {
        replication_manager_ = replication_manager;
    }

} // namespace core
