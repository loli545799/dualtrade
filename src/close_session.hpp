#pragma once
#include "dualtrade/runner.hpp"
#include "okx_group.hpp"
#include <boost/asio/thread_pool.hpp>
#include <future>
#include <thread>

namespace dt::okstream {
// Stop on the owner, execute a single detached REST operation on the
// auxiliary thread, merge on the owner. No socket or live OMS is captured.
class SessionClose {
public:
    struct Result {
        Report report;
        std::exception_ptr error;
    };
    // One helper owns each batch. A rate limit pauses ALL remaining work.
    // The follow-up starts with GET on a fresh connection. Unknown orders
    // remain charged and visible to the operator after the deadline.
    template<class ExecuteOne,class Sleep,class Now>
    static void drain(std::span<const CloseOrder> plans,bool limited,ExecuteOne execute,
                      Sleep sleep,Now now,auto finish) {
        auto deadline=now()+std::chrono::seconds(10);
        for (auto plan:plans) {
            Result result{plan.previous,{}};
            for (int attempt=0;attempt<2;++attempt) {
                if (limited) {
                    if (now()+safety::period>=deadline) break;
                    sleep(safety::period);
                    plan.check_first=true;
                    limited=false;
                }
                if (now()>=deadline) break;
                try {result=execute(plan);}
                catch (...) {result={plan.previous,std::current_exception()};}
                if (!throttled(result.error)) break;
                limited=true;
                if (result.report.filled>plan.previous.filled) plan.previous=result.report;
            }
            finish(plan.order,result);
        }
    }
private:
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
    void attach(Group& group,DemoCycle& cycle,asio::thread_pool& pool,Execute execute,bool retry_limit=false) {
        group.after_stop=[this,&cycle,&pool,execute=std::move(execute),retry_limit](std::exception_ptr reason) {
            try {
                auto plan=cycle.stop(reason,retry_limit);
                if (!plan) return;
                std::packaged_task<Result()> task([plan=*plan,execute,retry_limit,reason]{
                    if (!retry_limit) return execute(plan);
                    Result out{plan.previous,{}};
                    drain({&plan,1},throttled(reason),execute,
                          [](auto d){std::this_thread::sleep_for(d);},Clock::now,
                          [&](const auto&,Result r){out=r;});
                    return out;
                });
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
