#pragma once
#include "dualtrade/strategy.hpp"
#include <boost/asio/post.hpp>
#include <boost/asio/io_context.hpp>
#include <mutex>
#include <atomic>
#include <thread>
#include <functional>
#include <vector>

namespace dt::strategy {
struct Addressed {
    std::string base;
    Command cmd{};
};
std::optional<Addressed> parse_command(std::string_view);
class Control {
    struct Target {
        std::string name;
        boost::asio::io_context* io;
        std::function<void(Command)> apply;
    };
    std::mutex mutex_;
    std::vector<Target> targets_;
    std::atomic<bool>& kill_;
    unsigned expected_;
    std::jthread thread_;
    void read(std::stop_token);
    void send(const std::string&);
public:
    Control(bool enabled,unsigned expected,std::atomic<bool>& kill):kill_(kill),expected_(expected) {
        if (enabled) thread_=std::jthread([this](std::stop_token s){read(s);});
    }
    void attach(const Market& m,boost::asio::io_context& io,auto fn) {
        std::lock_guard guard(mutex_);
        targets_.push_back({m.base,&io,fn});
    }
    void detach(boost::asio::io_context& io) {
        std::lock_guard guard(mutex_);
        std::erase_if(targets_,[&](auto& t){return t.io==&io;});
    }
};
} // namespace dt::strategy
