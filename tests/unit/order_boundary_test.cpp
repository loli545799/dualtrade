#include <dualtrade/trading/order_state.hpp>
#include "dualtrade/manager.hpp"
#include "dualtrade/strategy.hpp"
#include "fixtures/count_allocations.hpp"

using namespace dt;
using strategy::ExecutionPort;
#define CHECK(x) do { if (!(x)) throw std::runtime_error(#x); } while (false)

namespace {
struct Shadow {
    static constexpr bool shadow=true, paper=false;
    Block place(const Order&, const Quote&);
    Block cancel(const Order&);
};
struct MissingTracker : Shadow { static constexpr bool shadow=false; };
struct Tracked : MissingTracker {
    ClientId key(unsigned);
    bool connected();
    unsigned generation();
    const ManagedOrder* find(std::string_view);
    void settle(const Order&, const Report&);
};
struct MissingFeed : Tracked { static constexpr bool paper=true; };
struct InvalidKey : Tracked { unsigned key(unsigned); };
struct Ambiguous : Shadow { static constexpr bool paper=true; };
static_assert(ExecutionPort<Shadow> && ExecutionPort<Tracked>);
static_assert(!ExecutionPort<MissingTracker> && !ExecutionPort<InvalidKey>);
static_assert(!ExecutionPort<MissingFeed> && !ExecutionPort<Ambiguous>);

void transitions(const Order& order) {
    ManagedOrder entry{Order{order.id}, {State::unknown, 1}};
    CHECK(merge_report(entry, order, {State::unknown, 1}, 50) == false);
    CHECK(!entry.order.size && !entry.update_ms);
    Report fill{State::partial, 1, 100};
    fill.exchange_id="order-1";
    fill.fee=-1;
    fill.fee_ccy="USD";
    CHECK(merge_report(entry, order, fill, 10) == true);
    CHECK(entry.order.parent == order.parent && entry.order.size == order.size);
    CHECK(merge_report(entry, order, fill, 11) == false);
    CHECK(merge_report(entry, order, {State::filled, 2}, 10) == false);
    CHECK(merge_report(entry, order, {State::live}, 12) == false);

    // A bad duplicate or terminal event must not mask the next valid update.
    fill.exchange_id="other";
    CHECK(!merge_report(entry, order, fill, 40));
    fill.exchange_id.clear();
    fill.state=State::canceled;
    fill.fee_ccy="EUR";
    CHECK(!merge_report(entry, order, fill, 41));
    CHECK(entry.update_ms == 11 && entry.report.state == State::partial);
    CHECK(merge_report(entry, order, {State::canceled, 1}, 12) == true);
    CHECK(entry.report.exchange_id == "order-1" && entry.report.average == 100);
    CHECK(entry.report.fee == -1 && entry.report.fee_ccy == "USD");
    CHECK(merge_report(entry, order, {State::filled, 2}, 13) == false);
    CHECK(entry.report.state == State::canceled && entry.update_ms == 12);
}
} // namespace

int main() {
    Order order{"dt000000000000000000000001", Side::sell, 100, 2};
    order.parent=7;
    OrderManager orders;
    orders.reserve(1, 1);
    Count allocations;
    count(allocations, [&] {
        transitions(order);
        for (auto report : {Report{State::partial}, Report{State::partial, 2},
                            Report{State::filled, 1}, Report{State::rejected, 1},
                            Report{State::live, 1}, Report{State::canceled, 3},
                            Report{State::expired, -1}, Report{static_cast<State>(99)}})
            CHECK(!orders.try_apply(order, report));
        CHECK(!orders.size() && !orders.active_size());
        orders.submit(order);
        CHECK(!orders.apply(order, {State::unknown}) && orders.active_size() == 1);
        CHECK(orders.apply(order, {State::accepted}));
        CHECK(!orders.apply(order, {State::accepted}));
        CHECK(orders.apply(order, {State::live}, 1));
        CHECK(!orders.apply(order, {State::accepted}, 2));
        CHECK(orders.apply(order, {State::filled, 2}, 3));
        CHECK(!orders.apply(order, {State::filled, 2}, 4));
        CHECK(!orders.active_size() && orders.size() == 1);
    });
    CHECK(!allocations.calls);
}
