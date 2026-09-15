#pragma once

#include "platform.hpp"
#include <memory>
#include <iostream>
#include <string>
#include <thread>

#include "Reactors/ReactorManager.hpp"
#include "utils/parseConfig.hpp"
#include "core/LSMtree.hpp"
#include "core/ReplicationManager.hpp"
#include "core/ReplicationConfig.hpp"

class Tinykv_Server
{
private:
    std::unique_ptr<Reactors::ReactorManager> reactor_manager_;
    std::shared_ptr<core::LSMtree> storage_;
    std::shared_ptr<core::ReplicationManager> replication_manager_;
    std::unique_ptr<std::thread> reactor_thread_;

    Utils::parseConfig server_config_;
    bool running_ = false;

public:
    Tinykv_Server(const char *config_file) : server_config_(config_file) {}

    ~Tinykv_Server()
    {
        Stop();
    }

    bool Initialize()
    {
        try
        {
            // 创建存储引擎配置
            core::LSMTreeConfig lsm_config;
            server_config_.config(lsm_config);
            
            // 创建存储引擎
            storage_ = std::make_shared<core::LSMtree>(lsm_config);

            // 创建复制配置
            core::ReplicationConfig replication_config;
            server_config_.config(replication_config);

            // 创建复制管理器
            replication_manager_ = std::make_shared<core::ReplicationManager>(replication_config, storage_);
            
            // 设置复制管理器到LSMtree
            storage_->SetReplicationManager(replication_manager_);

            // 创建Reactor管理器
            reactor_manager_ = std::make_unique<Reactors::ReactorManager>(
                server_config_.getValue("sub_reactor_count").empty() ? std::thread::hardware_concurrency() : std::stoi(server_config_.getValue("sub_reactor_count")));

            // 初始化Reactor管理器
            reactor_manager_->Initialize(storage_, replication_manager_);

            // 设置监听端口
            if (!reactor_manager_->GetMainReactor().SetListenSocket(std::stoi(server_config_.getValue("port"))))
            {
                return false;
            }

            running_ = true;

            return true;
        }
        catch (const std::exception &e)
        {
            std::cerr << "Exception during server initialization: " << e.what() << std::endl;
            return false;
        }
    }

    void Start()
    {
        if (!running_)
        {
            return;
        }

        // 打开存储引擎
        storage_->open();

        // 启动复制管理器
        if (replication_manager_)
        {
            replication_manager_->Start();
        }
        
        // 在新线程中启动Reactor管理器
        reactor_thread_ = std::make_unique<std::thread>([this]() {
            if (reactor_manager_)
            {
                reactor_manager_->Start();
            }
        });
    }

    void Stop()
    {
        if (running_)
        {
            // 停止Reactor管理器
            if (reactor_manager_)
            {
                reactor_manager_->Stop();
            }
            
            // 等待Reactor线程结束
            if (reactor_thread_ && reactor_thread_->joinable())
            {
                reactor_thread_->join();
                reactor_thread_.reset();
            }
            
            // 停止复制管理器
            if (replication_manager_)
            {
                replication_manager_->Stop();
            }
            
            // 关闭存储引擎，确保WAL被刷新
            if (storage_)
            {
                storage_->close();
            }
            
            running_ = false;
        }
    }

    const Utils::parseConfig &GetConfig() const { return server_config_; }
};