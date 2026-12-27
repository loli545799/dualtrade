#pragma once
#include "runtime/affinity.hpp"
#include "histogram.hpp"
#include "dualtrade/market.hpp"
#include <atomic>
#include <iostream>
#include <syncstream>
#include <thread>

namespace dt::profile {
// One producer per executor. Only the consumer walks and clears closed bins.
class Minutes {
    friend struct MinutesProbe;
    using Time=Clock::time_point;
    struct Row {Histogram<> data; unsigned number{};};
    std::array<Row,4> rows_{};
    alignas(64) std::atomic<unsigned> head_{};
    alignas(64) std::atomic<unsigned> tail_{};
    Time next_=Time::max();
    unsigned current_{},number_{},lost_{};
    bool missed_sample_{};
    Row* writing_=&rows_[0];
    std::jthread output_;
    void publish() noexcept {
        ++number_;
        missed_sample_=false;
        if (writing_) {
            writing_->number=number_;
            tail_.store(++current_,std::memory_order_release);
        } else ++lost_;
        writing_=current_-head_.load(std::memory_order_acquire)<rows_.size() ?
            &rows_[current_%rows_.size()] : nullptr;
    }
public:
    Minutes(unsigned worker,cpu_set_t mask):output_([this,worker,mask](std::stop_token stop) {
        // Reporting must never stop an executor or inherit its exclusive CPU.
        if (::sched_setaffinity(0,sizeof(mask),&mask))
            std::osyncstream(std::cerr)<<"minute reporter affinity unavailable\n";
        unsigned done=0;
        for (;;) {
            bool final=stop.stop_requested();
            if (done==tail_.load(std::memory_order_acquire)) {
                if (final) break;
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
                continue;
            }
            auto& row=rows_[done%rows_.size()];
            std::osyncstream out(std::cout);
            out<<"MINUTE worker="<<worker<<" minute="<<row.number<<' ';
            row.data.print(out,"ALL","t0-t2");
            out<<std::flush;
            row.data={};
            head_.store(++done,std::memory_order_release);
        }
        if (lost_) std::osyncstream(std::cerr)<<"MINUTE worker="<<worker<<" lost="<<lost_<<'\n';
    }) {}
    void start(Time now) noexcept {next_=now+std::chrono::minutes(1);}
    void advance(Time now) noexcept {
        while (now>=next_ && next_!=Time::max()) {
            publish();
            next_+=std::chrono::minutes(1);
        }
    }
    void add(Time t,std::int64_t elapsed) noexcept {
        advance(t);
        if (writing_) writing_->data.add(elapsed);
        else missed_sample_=true;
    }
    void finish(Time now) noexcept {
        advance(now);
        if (missed_sample_ || (writing_ && writing_->data.count())) publish();
        next_=Time::max();
    }
};
} // namespace dt::profile
