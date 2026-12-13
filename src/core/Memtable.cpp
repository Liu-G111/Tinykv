
#include <iostream>
#include <random>
#include <algorithm>
#include "core/Memtable.hpp"

namespace core
{

    // SkipListMemTable implementation
    SkipListMemTable::SkipListMemTable(int max_level)
        : max_level_(max_level),
          current_level_(0),
          size_(0),
          mem_usage_(0)
    {
        // 创建头节点
        head_ = std::make_shared<SkipListNode<Entry>>(Entry("", "", 0), max_level);
    }

    SkipListMemTable::~SkipListMemTable()
    {
        clear();
    }

    int SkipListMemTable::RandomLevel()
    {
        static std::random_device rd;
        static std::mt19937 gen(rd());
        static std::bernoulli_distribution dist(0.5);

        int level = 0;
        while (dist(gen) && level < max_level_)
        {
            level++;
        }
        return level;
    }

    bool SkipListMemTable::put(const std::string &key, const std::string &value, uint64_t timestamp)
    {
        std::lock_guard<std::mutex> lock(mutex_);

        // 创建新条目
        Entry new_entry(key, value, timestamp, false);

        // 计算内存使用
        size_t new_entry_size = key.size() + value.size() + sizeof(uint64_t) + sizeof(bool);

        // 查找插入位置
        auto current = head_;
        std::vector<std::shared_ptr<SkipListNode<Entry>>> update(max_level_ + 1);

        for (int i = current_level_; i >= 0; --i)
        {
            while (current->forward[i] != nullptr && current->forward[i]->value < new_entry)
            {
                current = current->forward[i];
            }
            update[i] = current;
        }

        // 移动到第0层
        current = current->forward[0];

        // 检查键是否已存在
        if (current != nullptr && current->value.key == key)
        {
            // 更新现有条目
            // 减去旧条目的内存使用
            mem_usage_ -= (current->value.key.size() + current->value.value.size() + sizeof(uint64_t) + sizeof(bool));
            // 更新值和时间戳
            current->value.value = value;
            current->value.timestamp = timestamp;
            current->value.is_deleted = false;
            // 加上新条目的内存使用
            mem_usage_ += new_entry_size;
            return true;
        }

        // 键不存在，创建新节点
        int random_level = RandomLevel();

        // 如果随机层数超过当前层数，更新头节点的forward指针
        if (random_level > current_level_)
        {
            for (int i = current_level_ + 1; i <= random_level; ++i)
            {
                update[i] = head_;
            }
            current_level_ = random_level;
        }

        // 创建新节点
        auto new_node = std::make_shared<SkipListNode<Entry>>(new_entry, random_level);

        // 更新各层的forward指针
        for (int i = 0; i <= random_level; ++i)
        {
            new_node->forward[i] = update[i]->forward[i];
            update[i]->forward[i] = new_node;
        }

        // 更新大小和内存使用
        size_++;
        mem_usage_ += new_entry_size;

        return true;
    }

    bool SkipListMemTable::remove(const std::string &key, uint64_t timestamp)
    {
        std::lock_guard<std::mutex> lock(mutex_);

        // 创建删除条目（墓碑标记）
        Entry delete_entry(key, "", timestamp, true);

        // 计算内存使用
        size_t entry_size = key.size() + sizeof(uint64_t) + sizeof(bool);

        // 查找插入位置
        auto current = head_;
        std::vector<std::shared_ptr<SkipListNode<Entry>>> update(max_level_ + 1);

        for (int i = current_level_; i >= 0; --i)
        {
            while (current->forward[i] != nullptr && current->forward[i]->value < delete_entry)
            {
                current = current->forward[i];
            }
            update[i] = current;
        }

        // 移动到第0层
        current = current->forward[0];

        // 检查键是否已存在
        if (current != nullptr && current->value.key == key)
        {
            // 更新现有条目为删除状态
            // 减去旧条目的内存使用
            mem_usage_ -= (current->value.key.size() + current->value.value.size() + sizeof(uint64_t) + sizeof(bool));
            // 更新为删除状态
            current->value.value = "";
            current->value.timestamp = timestamp;
            current->value.is_deleted = true;
            // 加上新条目的内存使用
            mem_usage_ += entry_size;
            return true;
        }

        // 键不存在，插入删除标记
        int random_level = RandomLevel();

        // 如果随机层数超过当前层数，更新头节点的forward指针
        if (random_level > current_level_)
        {
            for (int i = current_level_ + 1; i <= random_level; ++i)
            {
                update[i] = head_;
            }
            current_level_ = random_level;
        }

        // 创建新节点
        auto new_node = std::make_shared<SkipListNode<Entry>>(delete_entry, random_level);

        // 更新各层的forward指针
        for (int i = 0; i <= random_level; ++i)
        {
            new_node->forward[i] = update[i]->forward[i];
            update[i]->forward[i] = new_node;
        }

        // 更新大小和内存使用
        size_++;
        mem_usage_ += entry_size;

        return true;
    }

    // get_entry：根据键获取条目（包含墓碑标记）
    // 时间复杂度：O(log n)
    std::optional<Entry> SkipListMemTable::get_entry(const std::string &key) const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        auto current = head_;

        // 从最高层开始查找
        for (int i = current_level_; i >= 0; --i)
        {
            while (current->forward[i] != nullptr && current->forward[i]->value.key < key)
            {
                current = current->forward[i];
            }
        }

        // 移动到第0层
        current = current->forward[0];

        // 检查键是否存在
        if (current != nullptr && current->value.key == key)
        {
            return current->value;
        }

        return std::nullopt;
    }

    std::optional<std::string> SkipListMemTable::get(const std::string &key) const
    {
        auto entry = get_entry(key);
        if (entry.has_value() && !entry->is_deleted)
        {
            return entry->value;
        }
        return std::nullopt;
    }

    std::vector<Entry> SkipListMemTable::scan(const std::string &start_key, const std::string &end_key) const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        std::vector<Entry> result;

        if (!end_key.empty() && !start_key.empty() && end_key < start_key)
        {
            return result;
        }

        auto current = head_;

        // 定位到起始键（搜索最后一个小于start_key的节点）
        if (!start_key.empty())
        {
            for (int i = current_level_; i >= 0; --i)
            {
                while (current->forward[i] != nullptr &&
                       current->forward[i]->value.key < start_key)
                {
                    current = current->forward[i];
                }
            }
        }
        else
        {
            // 空字符串作为起始键，从head_开始
            current = current->forward[0];
        }

        // 遍历到结束键
        while (current != nullptr)
        {
            if (!end_key.empty() && current->value.key > end_key)
            {
                break;
            }

            // 只收集未删除的条目
            if (!current->value.is_deleted)
            {
                result.push_back(current->value);
            }
            current = current->forward[0];
        }

        return result;
    }

    std::vector<Entry> SkipListMemTable::scan_all(const std::string &start_key, const std::string &end_key) const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        std::vector<Entry> result;

        if (!end_key.empty() && !start_key.empty() && end_key < start_key)
        {
            return result;
        }

        auto current = head_;

        // 定位到起始键（搜索最后一个小于start_key的节点）
        if (!start_key.empty())
        {
            for (int i = current_level_; i >= 0; --i)
            {
                while (current->forward[i] != nullptr &&
                       current->forward[i]->value.key < start_key)
                {
                    current = current->forward[i];
                }
            }
        }
        else
        {
            // 空字符串作为起始键，从head_开始
            current = current->forward[0];
        }

        // 遍历到结束键
        while (current != nullptr)
        {
            if (!end_key.empty() && current->value.key > end_key)
            {
                break;
            }

            result.push_back(current->value);
            current = current->forward[0];
        }

        return result;
    }

    void SkipListMemTable::clear()
    {
        std::lock_guard<std::mutex> lock(mutex_);

        // 重新创建头节点
        head_ = std::make_shared<SkipListNode<Entry>>(Entry("", "", 0), max_level_);
        current_level_ = 0;
        size_ = 0;
        mem_usage_ = 0;
    }

    // MemTableManager implementation
    MemTableManager::MemTableManager(size_t max_size)
        : max_size_(max_size)
    {
        // 创建初始MemTable
        memtable_ = std::make_unique<SkipListMemTable>();
    }

    bool MemTableManager::Put(const std::string &key, const std::string &value, uint64_t timestamp)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return memtable_->put(key, value, timestamp);
    }

    bool MemTableManager::Remove(const std::string &key, uint64_t timestamp)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return memtable_->remove(key, timestamp);
    }

    std::optional<std::string> MemTableManager::Get(const std::string &key) const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        // 首先检查活跃MemTable中的条目（包括删除条目）
        auto active_entry = memtable_->get_entry(key);
        if (active_entry.has_value())
        {
            if (active_entry->is_deleted)
            {
                // 如果是删除条目，直接返回空
                return std::nullopt;
            }
            return active_entry->value;
        }

        // 检查不可变MemTable，找到最新版本的条目
        std::optional<Entry> latest_entry;

        for (const auto &immutable : immutable_memtables_)
        {
            for (const auto &entry : immutable.items())
            {
                if (entry.key == key)
                {
                    if (!latest_entry.has_value() || entry.timestamp > latest_entry->timestamp)
                    {
                        latest_entry = entry;
                    }
                }
            }
        }

        if (latest_entry.has_value())
        {
            if (!latest_entry.value().is_deleted)
            {
                return latest_entry.value().value;
            }
        }

        return std::nullopt;
    }

    std::vector<Entry> MemTableManager::scan(const std::string &start_key, const std::string &end_key) const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        std::vector<Entry> result;

        // 扫描活跃MemTable（包括删除标记）
        auto active_entries = memtable_->scan_all(start_key, end_key);
        result.insert(result.end(), active_entries.begin(), active_entries.end());

        // 扫描所有不可变MemTable（包括删除标记）
        for (const auto &immutable : immutable_memtables_)
        {
            for (const auto &entry : immutable.items())
            {
                if (entry.key >= start_key && entry.key <= end_key)
                {
                    result.push_back(entry);
                }
            }
        }

        // 按键和时间戳排序（保留最新的版本）
        if (!result.empty())
        {
            std::sort(result.begin(), result.end());

            // 去重，保留相同键的最新版本
            auto last = std::unique(result.begin(), result.end(), [](const Entry &a, const Entry &b)
                                    { return a.key == b.key; });
            result.erase(last, result.end());

            // 过滤掉已删除的条目
            std::vector<Entry> filtered_result;
            for (const auto &entry : result)
            {
                if (!entry.is_deleted)
                {
                    filtered_result.push_back(entry);
                }
            }
            result = filtered_result;
        }

        return result;
    }

    bool MemTableManager::should_flush() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return memtable_->MemoryUsage() >= max_size_;
    }

    const std::vector<Entry> &MemTableRotation::items() const
    {
        static const std::vector<Entry> kEmpty;
        return entries ? *entries : kEmpty;
    }

    MemTableRotation MemTableManager::switch_memtable()
    {
        std::lock_guard<std::mutex> lock(mutex_);

        // 扫描当前MemTable的所有条目（包括删除标记），做成一份只读快照。
        // 这是本函数唯一一次整表物化；之后所有使用者共享同一个 shared_ptr。
        auto snapshot = std::make_shared<const std::vector<Entry>>(memtable_->scan_all("", ""));

        // 添加到不可变MemTable列表（FIFO），分配单调递增的轮转 id
        MemTableRotation rotation;
        rotation.id = next_rotation_id_++;
        rotation.entries = snapshot;
        immutable_memtables_.push_back(std::move(rotation));

        // 创建新的活跃MemTable
        memtable_ = std::make_unique<SkipListMemTable>();

        // 返回同一份快照的另一个引用（只拷指针）
        return immutable_memtables_.back();
    }

    size_t MemTableManager::active_memtable_size() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return memtable_->MemoryUsage();
    }

    void MemTableManager::remove_immutable_memtable(uint64_t id)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = std::find_if(immutable_memtables_.begin(), immutable_memtables_.end(),
                               [id](const MemTableRotation &r) { return r.id == id; });
        if (it != immutable_memtables_.end())
        {
            immutable_memtables_.erase(it);
        }
    }

    size_t MemTableManager::immutable_memtable_count() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return immutable_memtables_.size();
    }

    bool MemTableManager::has_immutable() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return !immutable_memtables_.empty();
    }

    std::optional<MemTableRotation> MemTableManager::oldest_immutable() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (immutable_memtables_.empty())
        {
            return std::nullopt;
        }
        return immutable_memtables_.front();
    }

    std::vector<Entry> MemTableManager::immutable_entries() const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        std::vector<Entry> result;
        size_t total = 0;
        for (const auto &rotation : immutable_memtables_)
        {
            total += rotation.size();
        }
        result.reserve(total);
        for (const auto &rotation : immutable_memtables_)
        {
            result.insert(result.end(), rotation.items().begin(), rotation.items().end());
        }
        return result;
    }

} // namespace core
