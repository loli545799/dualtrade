#pragma once

#include "manager.hpp"

namespace dt {
class Journal;
class PublicApi {
    std::string get(std::string) const;
public:
    Market market;
    Transport& http;
    PublicApi(Market m, Transport& t) : market(std::move(m)), http(t) {
        if (auto* bound=t.bound_exchange(); bound && bound!=&market.adapter())
            throw std::invalid_argument("transport and exchange mismatch");
    }
    std::int64_t clock_offset() const;
    Rules rules() const;
    Quote quote() const;
};

// Single-threaded order owner for a single instrument and account.
// Data feeds can run on other threads using separate connections.
class Gateway {
    friend class WsOrders;
    friend class RecoveryGate;
    friend class DemoCycle;
    PublicApi api_;
    Keys keys_;
    std::int64_t offset_{};
    Clock::time_point synced_{}, prepared_{};
    bool ready_ = false;
    bool recovery_required_ = false;
    bool synchronizing_ = false;
    bool journal_unread_ = false;
    Rules rules_{};
    OrderManager orders_;
    Clock::time_point next_order_{};
    Reply call(Action, const Order&);
    void validate_place(const Order&, const Quote&) const;
    Block check_admission(const Order&,const Quote&,Clock::time_point) const noexcept;
    void register_place(const Order&,Clock::time_point);
    Report reconcile(const Order&, Report previous, bool closing);
public:
    Gateway(PublicApi api, Keys keys);
    void authenticate();
    AccountSnapshot account_snapshot();
    const Rules& prepare();
    // Import only the read-only checks from a separately authenticated
    // connection. Never replace this owner's OMS, recovery or rate state.
    bool refresh_from(const Gateway&) noexcept;
    bool preparation_current(Clock::time_point now) const noexcept {
        constexpr auto life=std::chrono::minutes(3);
        return ready_ && now>=synced_ && now>=prepared_ && now<=synced_+life && now<=prepared_+life;
    }
    OrderManager& orders() { return orders_; }
    const OrderManager& orders() const { return orders_; }
    void sync_orders(const OnOrder&);
    std::int64_t clock_offset() const noexcept {return offset_;}
    bool recovery_required() const noexcept { return recovery_required_; }
    // Reconcile all known active IDs, plus the venue snapshot when supported.
    // No order submission is ever replayed.
    void recover(const OnOrder& changed = {});
    std::size_t restore(const Journal&, const OnOrder& changed = {});
    Report query(const Order&);
    Report cancel(const Order&, Report previous = {});
    Report place(const Order&, const Quote&);
    Report cycle(const Order&, const Quote&);
};
} // namespace dt
