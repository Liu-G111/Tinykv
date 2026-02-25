#pragma once

#include <string>
#include <fstream>
#include <sstream>
#include <unordered_map>
#include "core/LSMtree.hpp"
#include "core/ReplicationConfig.hpp"

namespace Utils
{
    // 去除字符串前后的空白字符
    std::string trim(const std::string &str)
    {
        size_t first = str.find_first_not_of(" \t\n\r");
        if (first == std::string::npos)
            return "";
        size_t last = str.find_last_not_of(" \t\n\r");
        return str.substr(first, (last - first + 1));
    }

    // 将字符串转换为小写
    inline std::string to_lower(const std::string &str)
    {
        std::string result = str;
        for (auto &ch : result)
        {
            ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
        }
        return result;
    }

    // 将字符串转换为大写
    inline std::string to_upper(const std::string &str)
    {
        std::string result = str;
        for (auto &ch : result)
        {
            ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
        }
        return result;
    }

    class parseConfig
    {
    private:
        const char *config_file_;
        std::unordered_map<std::string, std::string> config_map_;

    public:
        parseConfig(const char *config_file)
            : config_file_(config_file)
        {
            init(std::string(config_file_));
        }
        void init(const std::string &config_file)
        {
            std::ifstream infile(config_file);
            if (!infile.is_open())
            {
                throw std::runtime_error("Could not open config file: " + config_file);
            }

            std::string line;
            while (std::getline(infile, line))
            {
                line = trim(line);
                if (line.empty() || line[0] == '#')
                {
                    continue; // 跳过空行和注释行
                }

                size_t delimiter_pos = line.find('=');
                if (delimiter_pos == std::string::npos)
                {
                    continue; // 无效行，跳过
                }

                std::string key = trim(line.substr(0, delimiter_pos));
                std::string value = trim(line.substr(delimiter_pos + 1));

                config_map_[key] = value;
            }

            infile.close();
        }

        const std::string &getValue(const std::string &key) const
        {
            auto it = config_map_.find(key);
            if (it != config_map_.end())
            {
                return it->second;
            }
            throw std::runtime_error("Key not found in config: " + key);
        }

        std::unordered_map<std::string, std::string> getAllConfigs() const { return config_map_; }

        void config(core::LSMTreeConfig &config) const
        {
            config.memtable_max_size = std::stoull(getValue("memtable_max_size"));
            config.level0_max_tables = std::stoull(getValue("level0_max_tables"));
            config.level_base_size = std::stoull(getValue("level_base_size"));
            config.level_multiplier = std::stoi(getValue("level_multiplier"));
            config.max_levels = std::stoi(getValue("max_levels"));
            config.data_dir = getValue("data_dir");

            // 处理布尔值
            std::string wal_value = to_lower(getValue("enable_wal"));
            if (wal_value == "true" || wal_value == "1")
            {
                config.enable_wal = true;
            }
            else if (wal_value == "false" || wal_value == "0")
            {
                config.enable_wal = false;
            }
            else
            {
                throw std::invalid_argument("Invalid value for enable_wal: " + wal_value);
            }

            config.block_size = std::stoull(getValue("block_size"));
            config.write_buffer_size = std::stoull(getValue("write_buffer_size"));
            config.sstable_size_limit = std::stoull(getValue("sstable_size_limit"));
        }

        void config(core::ReplicationConfig &config) const
        {
            config.node_role = getValue("node_role");
            config.master_address = getValue("master_address");
            config.master_port = std::stoi(getValue("master_port"));
            config.replica_timeout = std::stoi(getValue("replica_timeout"));
            config.heartbeat_interval = std::stoi(getValue("heartbeat_interval"));
            config.replica_factor = std::stoi(getValue("replica_factor"));
        }

   
    };

} // namespace utils