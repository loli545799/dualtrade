#pragma once
#include "dualtrade/runner.hpp"
#include "okx_group.hpp"
#include <boost/asio/thread_pool.hpp>
#include <future>

namespace dt::okstream {
// Stop on the owner, execute a single detached REST operation on the
// auxiliary thread, merge on the owner. No socket or live OMS is captured.
class SessionClose {
    std::future<Report> pending_;
    std::exception_ptr dispatch_error_;
public:
    using Execute=std::function<Report(const CloseOrder&)>;
    void attach(Group& group,DemoCycle& cycle,asio::thread_pool& pool,Execute execute) {
        group.after_stop=[this,&cycle,&pool,execute=std::move(execute)](std::exception_ptr reason) {
            try {
                auto plan=cycle.stop(reason);
                if (!plan) return;
                std::packaged_task<Report()> task([plan=*plan,execute]{return execute(plan);});
                auto future=task.get_future();
                // Asio treats packaged_task itself as a completion token and
                // would retrieve its future twice. Post a plain handler.
                asio::post(pool,[job=std::move(task)]() mutable {job();});
                pending_=std::move(future);
            } catch (...) {dispatch_error_=std::current_exception();}
        };
    }

    // Called after the pool has drained, including on an executor error.
    std::exception_ptr finish(DemoCycle& cycle) {
        if (dispatch_error_) return std::exchange(dispatch_error_,{});
        if (!pending_.valid()) return {};
        try {cycle.complete_close(pending_.get());}
        catch (...) {return std::current_exception();}
        return {};
    }
};
} // namespace dt::okstream
