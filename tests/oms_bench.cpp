#include "dualtrade/manager.hpp"
#include <algorithm>
#include <iostream>
#include <unordered_map>

namespace {
using namespace dt;
// Retain the previous scan as a reproducible control, with the same copy cost.
struct Scan {
    std::unordered_map<std::string, ManagedOrder> entries;
    std::vector<Order> active() const {
        std::vector<Order> result;
        for (const auto& [_, e] : entries)
            if (!terminal(e.report.state)) result.push_back(e.order);
        return result;
    }
};

auto ids(std::vector<Order> orders) {
    std::vector<std::string> result;
    for (auto& o : orders) result.emplace_back(o.id);
    std::sort(result.begin(), result.end());
    return result;
}

void run(int history) {
    constexpr int working = 32, n = 1000;
    Scan scan;
    OrderManager manager;
    for (int i=0; i<history+working; ++i) {
        auto suffix = std::to_string(i);
        Order o{"dt"+std::string(24-suffix.size(),'0')+suffix,Side::buy,100*unit,unit};
        Report r{i<history ? State::filled : State::live, i<history ? unit : 0};
        scan.entries.emplace(std::string(o.id),ManagedOrder{o,r});
        manager.apply(o,r);
    }
    if (ids(scan.active()) != ids(manager.active()) || manager.active_size()!=working)
        throw std::runtime_error("active index mismatch");
    std::vector<std::int64_t> a(n), b(n);
    std::size_t count{};
    auto measure = [&](const auto& source) {
        auto start = Clock::now();
        {
            auto snapshot = source.active();
            count += snapshot.size();
        }
        return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-start).count();
    };
    for (int i=-20; i<n; ++i) {
        const auto first=measure(scan);
        const auto second=measure(manager);
        if (i>=0) { a[i]=first; b[i]=second; }
    }
    std::sort(a.begin(),a.end());
    std::sort(b.begin(),b.end());
    std::cout << "OMS closed=" << history << " working=" << working << " samples=" << n
              << " scan_p50_ns=" << a[499] << " scan_p99_ns=" << a[989]
              << " index_p50_ns=" << b[499] << " index_p99_ns=" << b[989]
              << " checksum=" << count << '\n';
}
}
int main() {
    for (int history : {0,1000,10000,50000}) run(history);
}
