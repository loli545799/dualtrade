#pragma once

#include "orders.hpp"
#include <boost/unordered/unordered_flat_map.hpp>
#include <deque>

namespace dt {
struct ManagedOrder {
    Order order;
    Report report;
    std::int64_t update_ms{};
};

// Per-market, single writer. Merge cumulative fills from REST, WS and simulation.
class OrderManager {
    struct Node {
        ManagedOrder entry;
        std::size_t slot{};
    };
    // Appending to a deque preserves references. The flat index owns no text:
    // each key points at a published node's immutable client ID.
    std::deque<Node> nodes_;
    boost::unordered_flat_map<std::string_view, Node*> entries_;
    std::vector<Node*> active_;
    Node& insert(const Order&, Report, std::int64_t);
    void close(Node&) noexcept;
    friend class MatchingEngine;
    // Only the local simulator can determine a terminal state on disconnect.
    void cancel_simulated() noexcept;
public:
    OrderManager() = default;
    OrderManager(const OrderManager&) = delete;
    OrderManager& operator=(const OrderManager&) = delete;
    OrderManager(OrderManager&&) = default;
    OrderManager& operator=(OrderManager&&) = default;
    void reserve(std::size_t orders, std::size_t working);
    const ManagedOrder& submit(const Order&);
    bool apply(const Order&, Report, std::int64_t update_ms = 0);
    const ManagedOrder* find(std::string_view id) const;
    const ManagedOrder& at(std::string_view id) const { return entries_.at(id)->entry; }
    std::size_t active_size() const noexcept { return active_.size(); }
    std::vector<Order> active() const;
    size_t size() const { return entries_.size(); }
};

std::string okx_ws_login(const Keys&, std::int64_t timestamp_ms);
bool login_ok(std::string_view);
enum class OrderEvent { subscribe, notice, update };
using OnOrder = std::function<void(const ManagedOrder&)>;
OrderEvent apply_order_frame(const Market&, OrderManager&, std::string_view, const OnOrder&);
void apply_pending(const Market&, OrderManager&, const Reply&, const OnOrder&);
void watch_orders(const Market&, const Keys&, OrderManager&, std::chrono::seconds duration,
                  const std::function<void()>& synchronize, const OnOrder&, unsigned retries = 3);
} // namespace dt
