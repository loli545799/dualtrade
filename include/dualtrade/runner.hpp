#pragma once
#include "dispatch.hpp"
#include "quota.hpp"
#include "ws_orders.hpp"

namespace dt {
inline constexpr unsigned max_symbols=32;
struct Symbol {
    Market market;
    unsigned weight=1;
};
struct MultiOptions {
    unsigned workers=1, sources=1, ticks=20;
    bool pin=false;
    std::vector<int> cpus{}; // Explicit worker order implies pinning.
    bool shadow=false, sample_frames=false;
    unsigned seconds=0;
    bool split_credit=false;
};
struct RiskReport {
    unsigned symbol;
    Fixed delta;
    State state;
};
struct RiskSummary {
    unsigned reservations{},closed{};
    Fixed charged{};
};
Fixed gross(Fixed price,Fixed size,Fixed contract);

// Admissions share a process budget. Reports never grant credit. A partial
// fill is charged for the rest of this run, even after the order is closed.
class ProcessRisk {
    Quota<execution::process_cap> capital_;
    using Local=Credit<execution::process_cap,8*unit>;
    alignas(64) std::atomic<std::int64_t> next_ns_{};
    friend class RiskLane;
    friend struct RiskProbe;
    bool take(Fixed,Clock::time_point,Local*);
public:
    Fixed charged() const {return capital_.charged();}
};

class RiskLane {
    ProcessRisk& process_;
    ProcessRisk::Local credit_;
    bool split_;
    SpscRing<RiskReport,execution::working> queue_;
    struct Hold {std::uint64_t id{}; Fixed amount{};};
    PendingBatch<RiskReport,max_symbols*execution::working> pending_;
    std::array<std::array<Hold,execution::working>,max_symbols> open_{};
    friend struct RiskProbe;
    template<class Take>
    bool admit_if(unsigned symbol,Fixed amount,std::uint64_t id,Take take) {
        if (symbol>=max_symbols) return false;
        Hold* free=nullptr;
        for (auto& slot:open_[symbol]) {
            if (!slot.amount) free=&slot;
            else if (slot.id==id) return false;
        }
        if (!free || !flush() || !queue_.writable() || !take()) return false;
        *free={id,amount};
        // Only this producer can consume the free slot just observed.
        if (!queue_.try_push({symbol,amount,State::unknown})) std::terminate();
        return true;
    }
public:
    explicit RiskLane(ProcessRisk& risk,bool split=false)
        :process_(risk),credit_(risk.capital_),split_(split){}
    void release_credit() noexcept {credit_.release();}
    bool admit(unsigned symbol,Fixed amount,Clock::time_point now,std::uint64_t id=0);
    void settle(unsigned symbol,Fixed retained,State terminal_state,std::uint64_t id=0);
    bool flush();
    bool consume(RiskReport& r) {return queue_.try_pop(r);}
};
using WorkerTask=std::function<void(unsigned,std::span<const unsigned>,RiskLane&)>;
RiskSummary run_workers(std::span<const Symbol>,const MultiOptions&,const WorkerTask&);
void run_multi(std::span<const Symbol>,const MultiOptions&,const Keys* demo=nullptr);

// Only GETs leave the owner thread. A late result from a retired socket
// generation may never unpause a new session.
struct Reconcile {
    std::uint64_t generation{};
    std::vector<Order> active;
    Reply pending{};
    std::vector<Reply> replies;
    void read(const Market&,const Keys&,std::int64_t offset,Transport&);
};
class RecoveryGate {
    Gateway& gateway_;
    std::uint64_t generation_{}, connection_{};
    bool subscribed_{};
public:
    explicit RecoveryGate(Gateway& g):gateway_(g){disconnect();}
    void disconnect();
    std::uint64_t connection() const noexcept {return connection_;}
    bool ready() const {return subscribed_ && !gateway_.recovery_required();}
    Reconcile subscribed();
    bool current(const Reconcile& batch) const {
        return subscribed_ && generation_==batch.generation;
    }
    bool complete(const Reconcile&);
};

// A detached cleanup owns a copy of the order, never the live OMS.
// If a previous cancellation may have succeeded, first check its state.
struct CloseOrder {
    Order order;
    Report previous;
    bool check_first;
    Report execute(Gateway& rest) const;
};
bool throttled(std::exception_ptr) noexcept;
bool cancel_uncertain(std::exception_ptr) noexcept;

// A placement has one lifetime attempt. A reconnected private session can
// cancel only after a fresh REST reconciliation of this exact order.
class DemoCycle {
    Gateway& gateway_;
    RiskLane& risk_;
    unsigned index_;
    ClientId id_;
    bool attempted_{},closed_{},stopping_{};
    std::uint64_t canceled_on_{};
    void settle(const ManagedOrder&);
public:
    RecoveryGate gate;
    DemoCycle(Gateway& g,RiskLane& risk,unsigned index,ClientId id)
        :gateway_(g),risk_(risk),index_(index),id_(id),gate(g){}
    bool attempted() const {return attempted_;}
    bool closed() const {return closed_;}
    bool quote(WsOrders&,const Quote&);
    void reconcile(WsOrders&);
    std::optional<CloseOrder> stop(std::exception_ptr reason={},bool retry_limit=false);
    void complete_close(Report);
};
} // namespace dt
