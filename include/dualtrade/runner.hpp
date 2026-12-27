#pragma once
#include <dualtrade/runtime/workers.hpp>
#include "ws_orders.hpp"

namespace dt {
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
