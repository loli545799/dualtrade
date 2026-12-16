#pragma once
#include "dispatch.hpp"
#include "ws_orders.hpp"

namespace dt {
inline constexpr unsigned max_symbols=32;
struct Symbol {
    Market market;
    unsigned weight=1;
};
struct MultiOptions {
    unsigned workers=1, sources=1, ticks=20;
    bool pin=false, latest_only=false;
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
    alignas(64) std::atomic<Fixed> used_{};
    alignas(64) std::atomic<std::int64_t> next_ns_{};
    friend class RiskLane;
    bool take(Fixed, Clock::time_point);
public:
    Fixed charged() const {return used_.load();}
};

class RiskLane {
    ProcessRisk& process_;
    SpscRing<RiskReport,8> queue_;
    PendingBatch<RiskReport,max_symbols> pending_;
    std::array<Fixed,max_symbols> open_{};
public:
    explicit RiskLane(ProcessRisk& risk):process_(risk){}
    bool admit(unsigned symbol,Fixed amount,Clock::time_point now);
    void settle(unsigned symbol,Fixed retained,State terminal_state);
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
    std::uint64_t generation_{};
    bool subscribed_{};
public:
    explicit RecoveryGate(Gateway& g):gateway_(g){disconnect();}
    void disconnect();
    bool ready() const {return subscribed_ && !gateway_.recovery_required();}
    Reconcile subscribed();
    bool current(const Reconcile& batch) const {
        return subscribed_ && generation_==batch.generation;
    }
    bool complete(const Reconcile&);
};

// A deliberately bounded demo. Never replay a place or cancel, including
// after losing the write callback. Only the original client ID is managed.
class DemoCycle {
    Gateway& gateway_;
    RiskLane& risk_;
    unsigned index_;
    ClientId id_;
    bool attempted_{},cancel_sent_{},closed_{};
public:
    RecoveryGate gate;
    DemoCycle(Gateway& g,RiskLane& risk,unsigned index,ClientId id)
        :gateway_(g),risk_(risk),index_(index),id_(id),gate(g){}
    bool attempted() const {return attempted_;}
    bool closed() const {return closed_;}
    bool quote(WsOrders&,const Quote&);
    void reconcile(WsOrders&);
};
} // namespace dt
