#include "dualtrade/dispatch.hpp"
#include "dualtrade/ws_orders.hpp"
#include <algorithm>
#include <iostream>
#include <random>
#include <thread>
#include <future>
#include "adapters/okx/watch_lane.hpp"
#include <unordered_set>

namespace {
using namespace dt;
using namespace std::chrono_literals;
#define CHECK(x) do { if (!(x)) throw std::runtime_error("failed at " + std::to_string(__LINE__) + " " #x); } while (false)
template<class F> void must_fail(F f) {
    try { f(); } catch (const std::exception&) { return; }
    throw std::runtime_error("missing exception");
}
std::string id(unsigned n) {
    auto s = std::to_string(n);
    return "dt" + std::string(24-s.size(),'0') + s;
}

void watch_test() {
    std::promise<void> started,release;
    auto gate=release.get_future();
    std::vector<std::string> seen;
    const auto producer=std::this_thread::get_id();
    bool interrupted=false;
    WatchLane lane([&](std::string_view frame){
        if (frame=="sync") {
            started.set_value();
            gate.wait();
        }
        CHECK(std::this_thread::get_id()!=producer);
        seen.emplace_back(frame);
    },[&](auto){interrupted=true;});
    lane.push("sync");
    started.get_future().get();
    try {
        for (unsigned i=1; i<WatchLane::capacity; ++i) lane.push(id(i));
        must_fail([&]{lane.push("overflow");});
    } catch (...) { release.set_value(); throw; }
    release.set_value();
    lane.finish();
    CHECK(!interrupted && seen.size()==WatchLane::capacity && seen.front()=="sync");
    for (unsigned i=1; i<seen.size(); ++i) CHECK(seen[i]==id(i));
    must_fail([&]{lane.push("late");});
    WatchLane broken([](auto){throw ApiError("sync failure");},[&](auto){
        interrupted=true;
        throw std::runtime_error("socket already closed");
    });
    broken.push("sync");
    bool propagated=false;
    try { broken.finish(); } catch (const ApiError& e) { propagated=std::string_view(e.what())=="sync failure"; }
    CHECK(interrupted && propagated);
    must_fail([&]{broken.push("late");});
    std::size_t count=0;
    WatchLane rolling([&](auto msg){CHECK(msg==id(count)); ++count;},[](auto){});
    must_fail([&]{rolling.push(std::string(WatchLane::max_bytes+1,'x'));});
    for (unsigned i=0;i<16384;) {
        try { rolling.push(id(i)); ++i; }
        catch (const ApiError&) { std::this_thread::yield(); }
    }
    rolling.finish();
    CHECK(count==16384);
}

void deadline_test() {
    WsRequests pending;
    Clock::time_point zero{};
    pending.start(Action::place,id(0),zero);
    pending.start(Action::cancel,id(0),zero+1s);
    pending.start(Action::place,id(1),zero+2s);
    pending.finish("c"+id(0));
    CHECK(pending.earliest()==zero+3s && pending.size()==2);
    must_fail([&]{ pending.start(Action::place,id(1),zero+2s); });
    must_fail([&]{ pending.start(Action::place,id(2),zero+3s); });
    CHECK(!pending.contains("c"+id(0)) && pending.contains("p"+id(0)));
    pending.finish("p"+id(0));
    CHECK(pending.earliest()==zero+5s);
    pending.finish("p"+id(1));
    CHECK(pending.earliest()==Clock::time_point::max());
    for (int i=0; i<16; ++i) pending.start(Action::place,id(i),zero);
    must_fail([&]{ pending.start(Action::place,id(16),zero); });
    for (int i=0; i<16; ++i) pending.start(Action::cancel,id(i),zero);
    must_fail([&]{ pending.start(Action::cancel,id(16),zero); });
    CHECK(pending.size()==32);
    for (int i=15; i>=0; --i) {
        pending.finish("p"+id(i));
        pending.finish("c"+id(i));
    }
    CHECK(!pending.size() && pending.earliest()==Clock::time_point::max());
    pending.start(Action::cancel,id(1),zero+2s);
    pending.start(Action::cancel,id(2),zero);
    pending.start(Action::cancel,id(3),zero);
    CHECK(pending.earliest()==zero+3s);
    pending.finish("c"+id(2));
    CHECK(pending.earliest()==zero+3s);
    pending.finish("c"+id(3));
    CHECK(pending.earliest()==zero+5s);
}

void index_test() {
    OrderManager manager;
    std::unordered_set<std::string> expected;
    std::vector<Order> orders;
    std::mt19937 rng(42);
    for (int i=0; i<8192; ++i) {
        Order o{id(i),Side::buy,unit,2*unit};
        if (i%4==0) {
            CHECK(manager.apply(o,{State::canceled,0}));
            continue;
        }
        if (i%2) manager.submit(o);
        CHECK(manager.apply(o,{State::live,0},10));
        orders.push_back(o);
        expected.emplace(o.id);
    }
    // Rehash, move, and then exercise every swap-and-pop position.
    manager.reserve(20000,9000);
    auto moved = std::move(manager);
    std::shuffle(orders.begin(),orders.end(),rng);
    for (const auto& o:orders) {
        CHECK(moved.apply(o,{State::partial,unit},11));
        CHECK(!moved.apply(o,{State::live,0},10));
        CHECK(moved.apply(o,{State::canceled,unit},12));
        CHECK(!moved.apply(o,{State::canceled,unit},12));
        expected.erase(std::string(o.id));
        CHECK(moved.active_size()==expected.size());
        if (expected.size()%257==0) {
            auto remaining=expected;
            for (const auto& live:moved.active()) CHECK(remaining.erase(std::string(live.id))==1);
            CHECK(remaining.empty());
        }
    }
    CHECK(moved.active().empty() && moved.size()==8192);
    must_fail([&]{ moved.submit(orders.back()); });
}

void id_test() {
    for (int pos=0; pos<26; ++pos) {
        for (int c=0; c<256; ++c) {
            auto s=id(42);
            s[pos]=static_cast<char>(c);
            CHECK(valid_id(s)==(s.starts_with("dt") && s.find_first_not_of("0123456789abcdef",2)==s.npos));
        }
    }
}

void dispatch_test() {
    constexpr std::array<unsigned,12> weights{10,1,1,5,1,1,1,1,1,1,1,1};
    const auto owners=assign_shards(weights,3);
    std::array<unsigned,3> load{};
    for (unsigned i=0; i<weights.size(); ++i) load.at(owners[i])+=weights[i];
    CHECK(owners[0]!=owners[3] && load[0]==10 && load[1]==8 && load[2]==7);
    must_fail([&]{ (void)assign_shards(weights,0); });
    must_fail([&]{ (void)assign_shards(weights,13); });

    SpscRing<unsigned,2> slow, fast;
    must_fail([]{ BufferedDispatcher<unsigned,2,8> bad(9); });
    BufferedDispatcher<unsigned,2,8> shallow(1);
    shallow.attach(slow);
    CHECK(shallow.try_stage(0,42) && !shallow.try_stage(0,43));
    CHECK(shallow.flush()==1 && shallow.peak()==1);
    unsigned check{};
    CHECK(slow.try_pop(check) && check==42);
    BufferedDispatcher<unsigned,2,3> dispatcher;
    dispatcher.attach(slow);
    dispatcher.attach(fast);
    must_fail([&]{ dispatcher.attach(slow); });
    for (unsigned i=0; i<3; ++i) CHECK(dispatcher.try_stage(0,i));
    CHECK(!dispatcher.try_stage(0,3) && dispatcher.flush()==2);
    CHECK(dispatcher.try_stage(0,3) && dispatcher.try_stage(0,4) && !dispatcher.try_stage(0,5));
    unsigned out{};
    for (unsigned i=0; i<1000; ++i) {
        CHECK(!dispatcher.flush() && dispatcher.queued()==3);
        CHECK(dispatcher.try_stage(1,i) && dispatcher.flush()==1 && fast.try_pop(out) && out==i);
    }
    for (unsigned i=0; i<6; ++i) {
        CHECK(slow.try_pop(out) && out==i);
        CHECK(dispatcher.flush()==(i<4 ? 1u : 0u));
        if (!i) CHECK(dispatcher.try_stage(0,5));
    }
    CHECK(!dispatcher.queued() && !slow.try_pop(out));
    CHECK(dispatcher.commits()==1005 && dispatcher.peak()==3);
    CHECK(!slow.try_push_bulk({}));
    const std::array<unsigned,3> seq{6,7,8};
    CHECK(slow.try_push_bulk(seq)==2 && !slow.try_push_bulk(seq));
    CHECK(slow.try_pop(out) && out==6 && slow.try_pop(out) && out==7);
    std::array<unsigned,3> received{0,0,42};
    CHECK(slow.try_push(11) && slow.try_push(12) && !slow.try_pop_bulk({}));
    CHECK(slow.try_pop_bulk(received)==2 && received[0]==11 && received[1]==12 && received[2]==42);
    CHECK(!slow.try_pop_bulk(received));
}

void channel_test() {
    SpscRing<unsigned, 2> small;
    unsigned n=0;
    CHECK(!small.try_pop(n));
    CHECK(small.try_push(1) && small.try_push(2) && !small.try_push(3));
    CHECK(small.try_pop(n) && n==1 && small.try_push(3));
    CHECK(small.try_pop(n) && n==2 && small.try_pop(n) && n==3 && !small.try_pop(n));
    struct Payload { std::uint64_t seq, inverse, square; };
    SpscRing<Payload, 64> channel;
    constexpr std::uint64_t count=1'000'000;
    std::jthread writer([&](std::stop_token stop) {
        for (std::uint64_t i=0; i<count; ++i) {
            while (!channel.try_push({i,~i,i*i})) {
                if (stop.stop_requested()) return;
                std::this_thread::yield();
            }
        }
    });
    Payload p{};
    for (std::uint64_t i=0; i<count; ++i) {
        while (!channel.try_pop(p)) std::this_thread::yield();
        CHECK(p.seq==i && p.inverse==~i && p.square==i*i);
    }
    writer.join();
    CHECK(!channel.try_pop(p));
    std::jthread bulk([&](std::stop_token token) {
        std::array<Payload,79> pack{};
        for (std::uint64_t i=0; i<count;) {
            const auto len=std::min<std::uint64_t>(1+(i%pack.size()),count-i);
            for (std::uint64_t j=0; j<len; ++j) pack[j]={i+j,~(i+j),(i+j)*(i+j)};
            for (std::size_t pos=0; pos<len;) {
                if (token.stop_requested()) return;
                pos+=channel.try_push_bulk({pack.data()+pos,len-pos});
            }
            i+=len;
        }
    });
    std::array<Payload,97> received{};
    for (std::uint64_t i=0; i<count;) {
        const auto read=channel.try_pop_bulk({received.data(),1+i%received.size()});
        if (!read) std::this_thread::yield();
        for (std::size_t j=0; j<read; ++j,++i) {
            const auto& msg=received[j];
            CHECK(msg.seq==i && msg.inverse==~i && msg.square==i*i && i<count);
        }
    }
    bulk.join();
    CHECK(!channel.try_pop(p));
}
} // namespace

int main() try {
    watch_test();
    id_test();
    deadline_test();
    index_test();
    dispatch_test();
    channel_test();
    std::cout<<"PASS order watch backlog, deadlines, client IDs, active index, stalled lane, 2000000 SPSC messages\n";
} catch (const std::exception& e) {
    std::cerr<<e.what()<<'\n';
    return 1;
}
