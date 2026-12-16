#pragma once
#include "dualtrade/runner.hpp"
#include "okx_group.hpp"
#include <boost/asio/thread_pool.hpp>
#include <future>

namespace dt::okstream {
// Stop on the owner, execute a single detached REST operation on the
// auxiliary thread, merge on the owner. No socket or live OMS is captured.
class SessionClose {
    struct Result {
        Report report;
        std::exception_ptr error;
    };
    std::future<Result> pending_;
    std::exception_ptr dispatch_error_;
public:
    static Result run(const CloseOrder& plan,PublicApi api,const Keys& keys) {
        Gateway rest(api,keys);
        try {return {plan.execute(rest),{}};}
        catch (...) {
            // A GET may have observed a new fill before a subsequent
            // request was throttled. Preserve it without assuming closure.
            const auto* known=rest.orders().find(plan.order.id);
            return {{State::unknown,known ? known->report.filled : plan.previous.filled},
                    std::current_exception()};
        }
    }
    using Execute=std::function<Result(const CloseOrder&)>;
    void attach(Group& group,DemoCycle& cycle,asio::thread_pool& pool,Execute execute) {
        group.after_stop=[this,&cycle,&pool,execute=std::move(execute)](std::exception_ptr reason) {
            try {
                auto plan=cycle.stop(reason);
                if (!plan) return;
                std::packaged_task<Result()> task([plan=*plan,execute]{return execute(plan);});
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
        try {
            auto result=pending_.get();
            cycle.complete_close(result.report);
            return result.error;
        } catch (...) {return std::current_exception();}
    }
};
} // namespace dt::okstream
