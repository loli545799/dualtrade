#pragma once
#include "depth.hpp"
#include "manager.hpp"
#include <boost/static_string.hpp>
#include <algorithm>
#include <list>
#include <map>
#include <memory_resource>

namespace dt {
struct Fees {
    int maker_bps{}, taker_bps{};
};
struct Fill {
    boost::static_string<26> id;
    Fixed price, size, fee_usdt;
    bool maker;
    std::int64_t timestamp;
};

// Single-instrument paper book. No network or private API dependencies.
class MatchingEngine {
    struct Resting {
        const ManagedOrder* entry;
        Fixed ahead;
        std::int64_t placed;
    };
    struct Queue {
        std::pmr::list<Resting> fifo;
        Fixed external{};
        // Public book updates and individual prints travel on separate sockets.
        // Remember depth reductions until trade timestamps pass their watermark.
        static constexpr unsigned history=64;
        static_assert(history*safety::working<=1024);
        std::pmr::list<std::pair<std::int64_t,__int128_t>> reductions;
        void remember(std::int64_t at,Fixed amount) {
            if (reductions.size()==history) {
                // Use the later watermark. Late prints may be discounted
                // conservatively, but this never moves FIFO ahead quantities.
                auto oldest=reductions.front();
                reductions.pop_front();
                auto& next=reductions.front();
                next.first=std::max(oldest.first,next.first);
                next.second+=oldest.second;
            }
            reductions.emplace_back(at,amount);
        }
        explicit Queue(std::pmr::memory_resource* resource) : fifo(resource), reductions(resource) {}
    };
    struct Visible {
        Fixed previous{}, consumed{};
    };
    Market market_;
    Rules rules_;
    Fees fees_;
    OrderManager orders_;
    // All users run on the instrument owner. Declare the resource first so it
    // outlives both trees and every FIFO node, including on exception unwind.
    std::pmr::unsynchronized_pool_resource pool_;
    std::pmr::map<Fixed, Queue, std::greater<>> bids_{&pool_};
    std::pmr::map<Fixed, Queue> asks_{&pool_};
    std::pmr::map<Fixed, Visible> spent_bids_{&pool_}, spent_asks_{&pool_};
    boost::unordered_flat_map<boost::static_string<26>, std::pmr::list<Resting>::iterator> resting_;
    std::int64_t sequence_ = -1, last_trade_ = 0;
    const DepthBook* source_{};
    std::uint64_t revision_{};
    std::vector<Fill> fills_;
    void rest(const DepthBook&,const Order&,std::int64_t,const ManagedOrder*);
    bool synchronized(const DepthBook&) const noexcept;
    void check_book(const DepthBook&) const;
    Report sweep(const DepthBook&,const Order&);
    void execute(const ManagedOrder&, Fixed price, Fixed size, bool maker, std::int64_t ts);
public:
    MatchingEngine(Market, Rules, Fees fees = {});
    void reserve_orders(std::size_t total, std::size_t working) {
        orders_.reserve(total, working);
        resting_.reserve(working);
        fills_.reserve(working+DepthBook::capacity);
    }
    void prime() {
        // Reserve PMR size classes before starting a bounded paper session.
        std::array<void*,1024> nodes;
        for (auto size:{32u,48u,64u,80u,96u,112u,128u,144u,160u}) {
            for (auto& p:nodes) p=pool_.allocate(size,8);
            for (auto p:nodes) pool_.deallocate(p,size,8);
        }
    }
    void on_book(const DepthBook&, BookEvent);
    void on_trade(const Trade&);
    void disconnect() noexcept;
    void post(const DepthBook&, const Order&, std::int64_t placed_ms);
    Report ioc(const DepthBook&, const Order&);
    Block try_place(const DepthBook&,const Order&,const Quote&,Clock::time_point);
    Report cancel(std::string_view id);
    const OrderManager& orders() const { return orders_; }
    const auto& fills() const { return fills_; }
    void clear_fills() { fills_.clear(); }
};
} // namespace dt
