#include "adapters/okx/warm_path.hpp"
#include "strategy/strategy_registry.hpp"
#include "simulation/shadow_port.hpp"
#include "adapters/okx/signal_warmup.hpp"
#include "strategy/strategy_engine.hpp"
#include "adapters/okx/shadow.hpp"
#include <random>
#include "dualtrade/journal.hpp"
#include "dualtrade/runner.hpp"
#include "fixtures/ws_fixture.hpp"
#include "fixtures/count_allocations.hpp"
#include <boost/asio/steady_timer.hpp>
#include <filesystem>
#include <fstream>

namespace {
using namespace dt;
using namespace dt::okstream;
using namespace std::chrono_literals;
#define CHECK(x) do { if (!(x)) throw std::runtime_error("warm assertion line "+std::to_string(__LINE__)); } while(false)
unsigned random_ids{};

struct Sandbox {
    std::filesystem::path from=std::filesystem::current_path(),path;
    Sandbox() {
        auto name=(std::filesystem::temp_directory_path()/"dualtrade-warm-XXXXXX").string();
        CHECK(::mkdtemp(name.data()));
        path=name;
        std::filesystem::current_path(path);
    }
    ~Sandbox() {
        std::filesystem::current_path(from);
        std::filesystem::remove(path/"demo.journal");
        std::filesystem::remove(path);
    }
    std::string contents() {
        std::ifstream file("demo.journal");
        return std::string(std::istreambuf_iterator<char>(file),{});
    }
};

void verify_histogram() {
    using H=profile::Histogram<true>;
    std::vector<std::int64_t> numbers{INT64_MIN,INT64_MAX,-1,0,1,255,256,257,100000001};
    std::mt19937_64 rng(4242);
    for (unsigned i=0;i<100000;++i) numbers.push_back(std::int64_t(rng()>>(rng()%61))*(i%2 ? -1 : 1));
    H left,right;
    CHECK(!left.quantile(999) && !left.maximum());
    for (unsigned i=0;i<numbers.size();++i) (i%2 ? left : right).add(numbers[i]);
    left.merge(right);
    std::sort(numbers.begin(),numbers.end());
    CHECK(left.count()==numbers.size() && left.maximum()==numbers.back());
    for (unsigned p=1;p<=1000;++p) {
        auto exact=numbers[(numbers.size()*p-1)/1000];
        auto approx=left.quantile(p);
        auto diff=exact>=approx ? std::uint64_t(exact)-approx : std::uint64_t(approx)-exact;
        CHECK(diff<H::width(exact));
    }
    using S=profile::ShadowStats;
    CHECK(S::bucket(99us)==S::idle0 && S::bucket(100us)==S::idle1 &&
          S::bucket(1ms)==S::idle2 && S::bucket(10ms)==S::idle3 && S::bucket(100ms)==S::idle4);
}

void exercise(Venue v,Sandbox& sandbox) {
    ws_fixture::Mock http(v);
    Gateway gateway({http.m,http},fixtures::keys);
    auto rules=gateway.prepare();
    auto reads=http.reads;
    auto id=Journal(http.m).reserve(1).front();
    auto journal=sandbox.contents();
    CHECK(!journal.empty());
    auto random_before=random_ids;
    CHECK(random_before>0);
    ProcessRisk risk;
    RiskLane lane(risk);
    CHECK(lane.admit(0,unit,Clock::now()));
    RiskReport report;
    CHECK(lane.consume(report));
    Order order{id,Side::buy,unit,unit};
    gateway.orders().apply(order,{State::live,0});
    WsWriteQueue writes;
    unsigned publishes{};
    WsOrders ws(gateway,writes,[&](bool){++publishes;});
    ws.receive(ws_fixture::subscribe(http.m),{});
    ws.cancel(id);
    auto deadline=ws.next_deadline();
    std::string pending(writes.front());
    CHECK(publishes==1 && ws.outstanding()==1);
    QuoteWarmup warm(http.m,rules);
    CHECK(!warm.warm());
    warm.remember("{}");
    CHECK(!warm.warm());
    auto frame=fixtures::frames[fixtures::idx(v)];
    auto source=std::string(frame);
    warm.remember(source);
    source.clear(); // cache must own a copy, as the Beast read buffer is reused
    strategy::SignalWarmup signals(http.m,rules);
    signals.remember(frame);
    auto data=std::make_unique<strategy::Metrics>();
    strategy::ShadowPort output(http.m,rules);
    RunStop kill{};
    strategy::Engine<strategy::Imbalance,strategy::ShadowPort> owner(http.m,rules,{},output,*data,kill);
    owner.d.position.net=unit;
    owner.serial=7;
    owner.d.strategy.bid=2;
    owner.d.strategy.ask=1;
    Quote q;
    CHECK(try_quote(http.m,frame,q)==WireStatus::ok);
    auto qty=owner.d.strategy.warm(q,rules).size;
    auto parent=owner.parents.submit({1,strategy::Algorithm::twap,Side::buy,qty,q.bid,0,
        q.received,q.received+1s,1,1,false},q,rules,q.received);
    CHECK(parent);
    parent->placed(7,parent->plan(q.received,q,rules));
    Count hot;
    count(hot,[&] {
        CHECK(warm.warm());
        for (int i=0;i<1000;++i) {
            CHECK(signals.run(std::as_const(owner.d.strategy)));
            warm.remember(frame);
            CHECK(warm.warm());
        }
    });
    CHECK(!hot.calls && warm.runs()==1001 && warm.skipped()==1);
    CHECK(owner.serial==7 && owner.d.position.net==unit && owner.d.strategy.bid==2 &&
          owner.d.strategy.ask==1 && !kill && owner.d.intents.values().empty());
    CHECK(parent->children==1 && parent->working==qty && parent->child==7 && !parent->filled &&
          parent->phase==strategy::Phase::working && output.bytes().empty());
    using S=profile::ShadowStats;
    auto stats=std::make_unique<S>();
    profile::ShadowPath path(http.m,rules,2,*stats);
    Count shadow;
    // Keep all external state and one live request outstanding during the run.
    std::string snapshot=R"({"arg":{"channel":"books","instId":")"+http.m.symbol+
        R"("},"action":"snapshot","data":[{"bids":[["3","1","0","1"]],"asks":[["4","1","0","1"]],"seqId":2,"prevSeqId":-1,"ts":"3","checksum":0}]})";
    CHECK(path.depth(0,snapshot,Clock::now(),{},Clock::time_point::max())==WireStatus::ok);
    count(shadow,[&]{
        for (unsigned i=0;i<1000;++i) {
            path.bbo.reset();
            auto now=Clock::now();
            CHECK(path.quote(0,frame,now,now-100us,true)==WireStatus::ok);
            CHECK(path.quote(1,frame,Clock::now(),now,true)==WireStatus::ok);
            path.books.reset();
            CHECK(path.depth(1,snapshot,Clock::now(),{},Clock::time_point::max())==WireStatus::ok);
        }
    });
    CHECK(!shadow.calls && stats->dist[S::total].count()==1000 && stats->bbo_rx==2000);
    CHECK(stats->dist[S::encoded].count()==1000 && stats->dist[S::idle1].count()==1000);
    CHECK(stats->dist[S::rows].maximum()==2 && stats->dist[S::depth_total].count()==1001);
    CHECK(stats->zero==1001 && stats->present==1001 && !stats->gaps);
    std::cout<<"SHADOW "<<http.m.symbol<<" accepted=1000 duplicates=1000 snapshots=1000 allocations="
             <<shadow.calls<<'\n';
    boost::asio::io_context io(1);
    bool stopped=false;
    boost::asio::steady_timer stop(io);
    auto run=[&](WsLoopOptions options) {
        stopped=false;
        io.restart();
        stop.expires_after(15ms);
        stop.async_wait([&](auto ec){CHECK(!ec);stopped=true;});
        auto before=warm.runs();
        run_ws_loop(io,stopped,options,&warm);
        CHECK(io.stopped() && stopped);
        CHECK((warm.runs()>before)==bool(options.warm_us));
    };
    run({});
    run({false,1000});
    run({true,0});
    run({true,1000});
    CHECK(ws.ready() && ws.outstanding()==1 && deadline==ws.next_deadline());
    CHECK(publishes==1 && writes.size()==1 && writes.front()==pending);
    CHECK(gateway.orders().size()==1 && gateway.orders().active_size()==1);
    auto& entry=gateway.orders().at(id);
    CHECK(entry.report.state==State::live && !entry.report.filled && entry.order.price==unit);
    CHECK(!gateway.recovery_required() && http.reads==reads);
    CHECK(risk.charged()==unit && !lane.consume(report));
    CHECK(random_ids==random_before && journal==sandbox.contents());
    ws.receive(ws_fixture::single_reply(id),{});
    CHECK(ws.outstanding()==0);
    std::cout<<"WARM "<<http.m.symbol<<" samples=1001 allocations="<<hot.calls
             <<" unchanged=oms,risk,journal,ids,writes,requests,transport\n";
}
} // namespace

// Observe the existing ID source in this executable only.
extern "C" int __real_RAND_bytes(unsigned char*,int);
extern "C" int __wrap_RAND_bytes(unsigned char* data,int n) {
    ++random_ids;
    return __real_RAND_bytes(data,n);
}

int main() {
    auto original=profile::affinity();
    if (CPU_COUNT(&original)>1) {
        boost::asio::io_context io;
        bool rejected=false;
        try {run_ws_loop(io,false,{true,0},nullptr);}
        catch (const std::invalid_argument&) {rejected=true;}
        CHECK(rejected);
    }
    profile::pin(profile::select_cpus(original,1).front());
    verify_histogram();
    Sandbox sandbox;
    exercise(Venue::okx_spot,sandbox);
    exercise(Venue::okx_swap,sandbox);
}
