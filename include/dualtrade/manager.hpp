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
    // Published nodes stay address-stable on append. Keys own the inline
    // bytes independently, including across map rehashes and OMS moves.
    struct Hash {
        using is_transparent=void;
        std::size_t operator()(std::string_view key) const noexcept {
            return boost::hash<std::string_view>{}(key);
        }
    };
    struct Equal {
        using is_transparent=void;
        bool operator()(std::string_view a,std::string_view b) const noexcept { return a==b; }
    };
    std::deque<Node> nodes_;
    boost::unordered_flat_map<ClientId,Node*,Hash,Equal> entries_;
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
    // nullopt is invalid input, false means a duplicate or an older report.
    std::optional<bool> try_apply(const Order&, Report, std::int64_t update_ms = 0);
    bool apply(const Order&, Report, std::int64_t update_ms = 0);
    const ManagedOrder* find(std::string_view id) const;
    const ManagedOrder& at(std::string_view id) const { auto it=entries_.find(id);
        if (it==entries_.end()) throw std::out_of_range("unknown client ID");
        return it->second->entry; }
    void for_each_active(auto visit) const noexcept {
        for (const auto* node:active_) visit(node->entry.order);
    }
    std::size_t active_size() const noexcept { return active_.size(); }
    std::vector<Order> active() const;
    size_t size() const { return entries_.size(); }
};

std::string okx_ws_login(const Keys&, std::int64_t timestamp_ms);
bool login_ok(std::string_view);
enum class OrderEvent { subscribe, notice, update, malformed };
using OnOrder = std::function<void(const ManagedOrder&)>;
OrderEvent apply_order_frame(const Market&, OrderManager&, std::string_view, const OnOrder&);
void apply_pending(const Market&, OrderManager&, const Reply&, const OnOrder&);
void watch_orders(const Market&, const Keys&, OrderManager&, std::chrono::seconds duration,
                  const std::function<void()>& synchronize, const OnOrder&, unsigned retries = 3);
} // namespace dt
