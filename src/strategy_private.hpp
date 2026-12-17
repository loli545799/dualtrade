#pragma once
#include "close_session.hpp"
#include "dualtrade/journal.hpp"
#include "dualtrade/strategy.hpp"
#include <mutex>

namespace dt::strategy {
// Constructed only after validation of the explicit demo mode. The REST
// helper receives copies, never references into the executor-owned OMS.
struct PrivateSetup {
    RiskLane& risk;
    unsigned index;
    const Keys* keys;
    std::mutex& journal;
    boost::asio::thread_pool* helper;
    RunStop& kill;
    std::atomic<unsigned>& ready;
};
class OkxWsPort {
    const Market& market_;
    PrivateSetup setup_;
    Rules rules_;
    Https http_;
    Gateway gateway_;
    RecoveryGate gate_;
    Journal journal_;
    std::vector<std::string> ids_;
    boost::unordered_flat_map<std::string_view,unsigned> lookup_;
    unsigned used_{};
    bool recorded_{},opened_{},closing_{},limited_{};
    okstream::Group& group_;
    okstream::Channel* channel_{};
    Tokens places_,cancels_;
    WriteTrace trace_;
    std::unique_ptr<WsOrders> router_;
    std::future<Reconcile> sync_;
    struct Preparation;
    std::future<std::unique_ptr<Preparation>> refresh_;
    Time refresh_at_{};
    okstream::Flow receive(std::string_view);
    std::exception_ptr failure_;
    std::array<Time,execution::pool> deadlines_{};
    std::array<std::int64_t,execution::pool> errors_{},cancel_errors_{};
    unsigned index(std::string_view) const noexcept;
    void reconcile();
    void record();
public:
    static constexpr bool shadow=false,paper=false;
    PositionBook initial;
    OkxWsPort(const Market&,Rules,PrivateSetup,okstream::Group&,unsigned);
    ~OkxWsPort();
    std::string_view key(unsigned n) const noexcept {return ids_[n];}
    bool connected() const noexcept {return !group_.stopped && channel_->active && router_ && router_->ready() && gate_.ready() && !failure_;}
    std::uint64_t generation() const noexcept {return gate_.connection();}
    const ManagedOrder* find(std::string_view id) const noexcept {return gateway_.orders().find(id);}
    Block place(const Order&,const Quote&) noexcept;
    Block cancel(const Order&) noexcept;
    void settle(const Order&,const Report&) noexcept;
    void pump() noexcept;
    // Report the launch separately from steady-state polling.
    bool service(Time refresh_clock=Clock::now());
    bool prepared(Time now) const noexcept {return gateway_.preparation_current(now);}
    std::int64_t take_cancel_error(Id id) noexcept {
        return id && id<=used_ ? std::exchange(cancel_errors_[id-1],0) : 0;
    }
    void attach(auto& engine) {
        channel_->frame=[this,&engine](std::string_view frame,Time) {
            auto flow=receive(frame);
            // Observe ACKs before the next read can replace them with fills.
            if (engine.observing && flow==okstream::Flow::more) {
                engine.now=Clock::now();
                engine.refresh();
                engine.drain();
            }
            return flow;
        };
    }
    void closing() noexcept {closing_=true; if (router_) router_->stop_placements();}
    bool pending() const noexcept;
    std::int64_t error(std::string_view id) const noexcept;
    void cleanup();
    const WriteTrace& writes() const noexcept {return trace_;}
    void compare(const PositionBook&,std::ostream&);
};
static_assert(ExecutionPort<OkxWsPort>);
} // namespace dt::strategy
