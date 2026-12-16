#pragma once
#include "dualtrade/orders.hpp"
#include <array>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace dt {
// Read-only order monitoring only. One producer (socket executor), one
// consumer (sole owner of REST sync, order application and user callbacks).
class WatchLane {
public:
    static constexpr std::size_t capacity=64, max_bytes=256*1024;
    using Consume=std::function<void(std::string_view)>;
    using Interrupt=std::function<void(std::exception_ptr)>;
private:
    std::array<std::string,capacity> frames_;
    std::mutex lock_;
    std::condition_variable wake_;
    std::size_t head_{}, size_{};
    bool closed_{};
    std::exception_ptr failure_;
    Consume consume_;
    Interrupt interrupt_;
    std::thread worker_;

    void run() noexcept {
        try {
            std::unique_lock guard(lock_);
            for (;;) {
                wake_.wait(guard,[this]{return closed_ || size_;});
                if (!size_) return;
                const auto& front=frames_[head_];
                // Keep this slot counted until the callback has returned.
                guard.unlock();
                consume_(front);
                guard.lock();
                head_=(head_+1)%capacity;
                --size_;
            }
        } catch (...) {
            auto error=std::current_exception();
            {
                std::lock_guard guard(lock_);
                closed_=true;
                failure_=error;
            }
            // A failed wakeup cannot suppress the original error at join.
            try { interrupt_(error); } catch (...) {}
        }
    }
    void close() {
        if (!worker_.joinable()) return;
        {
            std::lock_guard guard(lock_);
            closed_=true;
        }
        wake_.notify_one();
        worker_.join();
    }
public:
    WatchLane(Consume consume, Interrupt interrupt)
        : consume_(std::move(consume)), interrupt_(std::move(interrupt)) {
        for (auto& slot:frames_) slot.reserve(2048);
        worker_=std::thread([this]{run();});
    }
    ~WatchLane() { close(); }
    void push(std::string_view message) {
        if (message.size()>max_bytes) throw ApiError("oversized order watch frame");
        std::unique_lock guard(lock_);
        if (failure_) std::rethrow_exception(failure_);
        if (closed_ || size_==capacity) throw ApiError("order watch backlog unavailable; reconcile");
        frames_[(head_+size_)%capacity].assign(message);
        const bool idle=size_++==0;
        guard.unlock();
        if (idle) wake_.notify_one();
    }
    // Called by the producer after it stops posting. Drains in wire order.
    void finish() {
        close();
        if (failure_) std::rethrow_exception(failure_);
    }
};
} // namespace dt
