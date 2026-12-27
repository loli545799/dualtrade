#include "strategy.hpp"
#include "strategy/strategy_registry.hpp"
#include "simulation/shadow_port.hpp"
#include "adapters/okx/strategy_market.hpp"
#include "adapters/okx/strategy_private.hpp"
#include <dualtrade/execution.hpp>
#include <dualtrade/connection_context.hpp>
#if !defined(DT_LIMITS_LOOPBACK) || !defined(DT_CONTEXT_LOOPBACK) || defined(DT_LIMITS_PRODUCTION) || defined(DT_CONTEXT_PRODUCTION)
#error "The loopback client requires isolated policies"
#endif
#include "../tests/fixtures/count_allocations.hpp"
#include <csignal>
#include <filesystem>
#include <syncstream>

namespace lab {
namespace ws=dt::okstream;
const Keys fake{"loopback","example","fixture"};
struct Session {
    Load load;
    Parameters params;
    std::atomic<unsigned> ready{},armed{};
    std::atomic<bool> stop{};
    std::mutex journal;
    RunStop kill;
    cpu_set_t control=profile::affinity();
    boost::asio::thread_pool helper{2};
    std::atomic<std::int64_t> start{};
    unsigned capacity;
    bool refresh_probe{};
    explicit Session(Args& args):load(args),capacity(args.num("--capacity",160000,4000000,1)) {
        refresh_probe=args.num("--refresh-probe",0,1);
        auto depth=args.get("--depth","five");
        if (depth!="five" && depth!="delta") throw std::invalid_argument("depth");
        params.levels=depth=="five" ? 5 : 400;
        params.incremental=depth=="delta";
        params.pool=args.num("--pool",4096,execution::pool,1);
        execution::active=args.num("--active",48,execution::working,1);
        execution::position_cap=execution::capital=args.num("--capital",1000000,100000000,1)*unit;
        execution::interval=std::chrono::microseconds(args.num("--interval-us",0,1000000));
        execution::tokens=args.num("--factor",1,100,1)*safety::single;
        execution::priority=args.num("--priority",1,1);
        execution::merge=args.num("--merge",1,1);
        args.finish();
    }
};
struct Write {
    std::int64_t queued,sent,complete,blocked;
    unsigned symbol,cancel;
};
static_assert(sizeof(Write)==40);
struct Worker {
    profile::FrameWindow window;
    profile::Minutes minutes;
    Log<Sample> quotes;
    unsigned ends{},frames{},gaps{},recoveries{};
    std::int64_t recovery_ns{};
    Count work{},network{},service{};
    std::size_t launches{},launch_new{},launch_min{},launch_max{};
    Worker(Session& run,unsigned lane):minutes(lane,run.control),quotes(run.capacity) {}
};

template<bool Private> struct Feed {
    using Port=std::conditional_t<Private,OkxWsPort,ShadowPort>;
    using Signal=std::conditional_t<Private,Stress,Imbalance>;
    Session& run;
    Worker& worker;
    unsigned id;
    ws::Group group;
    Metrics stats;
    Port port;
    Engine<Signal,Port> e;
    MarketFlow<Signal,Port> flow;
    Time outage{};
    static Port make(const Market& m,Rules r,PrivateSetup setup,ws::Group& group,unsigned pool) {
        if constexpr (Private) return Port(m,r,setup,group,pool);
        else return Port(m,r);
    }
    Feed(net::Context& ctx,Session& session,Worker& w,RiskLane& lane,unsigned index,const Market& m,Rules r)
        :run(session),worker(w),id(index),group(ctx,m),
         port(make(m,r,{lane,id,&fake,run.journal,&run.helper,run.kill,run.ready},group,run.params.pool)),
         e(m,r,run.params,port,stats,run.kill),flow(e,w.window,2,run.params.levels==5) {
        if constexpr (Private) {
            e.d.strategy.config=&run.load;
            port.attach(e);
            e.initialize_position(port.initial);
            e.recovering=true;
        }
        for (unsigned i=0;i<2;++i) for (unsigned kind=0;kind<3;++kind) {
            unsigned c=kind==2?3:kind && flow.shallow?2:kind;
            auto path=(c==3?"/ws/v5/business?lane=":"/ws/v5/public?lane=")+std::to_string(i);
            group.add(path,ws::subscribe(m,std::string(channels[c])),
                [this,i,kind,subscribed=false](View msg,Time t0) mutable {
                    if (msg=="END") {++worker.ends;return ws::Flow::more;}
                    if (!subscribed) {
                        if (!msg.starts_with(R"({"event":"subscribe")")) return ws::Flow::malformed;
                        subscribed=true;
                        ++run.ready;
                        return ws::Flow::more;
                    }
                    auto prior=stats.latency.count();
                    auto status=kind==0 ? flow.quote(i,msg,t0) :
                        kind==1 ? flow.book(i,msg,t0) : flow.trade(i,msg,t0);
                    if (status!=WireStatus::ok) {
                        std::osyncstream(std::cerr)<<"FEED_ERROR s="<<id<<" kind="<<kind
                            <<" status="<<int(status)<<" prefix="<<msg.substr(0,140)<<'\n';
                        return ws::Flow::gap;
                    }
                    if (kind==0 && stats.latency.count()!=prior)
                        worker.quotes.push({ns(t0),ns(e.decision),e.d.quote.sequence,id,0,i,unsigned(msg.size())});
                    ++worker.frames;
                    worker.window.finish(t0,Timer::now(),kind==1);
                    return ws::Flow::more;
                });
        }
        group.after_stop=[this](auto err){if (err) run.stop=true;};
    }
    bool probed{};
    void service(bool stable=false) {
        if (group.failure) std::rethrow_exception(group.failure);
        if constexpr (Private) {
            // The short fixture advances only the refresh scheduler once.
            // Order deadlines, preparation validity and I/O use the real clock.
            bool advance=stable && run.refresh_probe && !probed;
            auto before=worker.service.calls;
            if (port.service(Timer::now()+(advance ? 2min : 0min)) && stable) {
                probed=true;
                auto n=worker.service.calls-before;
                worker.launch_min=worker.launches ? std::min(n,worker.launch_min) : n;
                worker.launch_max=std::max(n,worker.launch_max);
                ++worker.launches;
                worker.launch_new+=n;
            }
            if (e.observing) {
                if (!port.connected() && outage==Time{}) {
                    outage=Timer::now();
                    ++worker.gaps;
                } else if (port.connected() && outage!=Time{}) {
                    worker.recovery_ns+=ns()-ns(outage);
                    ++worker.recoveries;
                    outage={};
                }
            }
        }
    }
    void tick() {
        e.tick(Timer::now());
        if (e.failed) throw ApiError("engine failure");
        for (auto& p:e.parents.all()) if (p.filled+p.working>p.request.quantity)
            throw ApiError("parent quantity exceeded");
    }
    void save(std::ofstream& file) {
        if constexpr (Private) {
            auto& trace=port.writes();
            if (trace.dropped) throw ApiError("write trace capacity");
            for (unsigned i=0;i<trace.size;++i) {
                auto& r=trace.rows[i];
                Write item{ns(r.queued),ns(r.initiated),ns(r.completed),r.token_ns,id,r.action==Action::cancel};
                file.write(reinterpret_cast<char*>(&item),sizeof item);
            }
        }
    }
};
void control(View path) {
    Market m(Venue::okx_swap,"BTC");
    if (Https(m).send(Request(std::string(path))).status!=200) throw ApiError("mock barrier failed");
}

template<bool Private> void execute(Session& run,std::span<const Symbol> symbols) {
    using F=Feed<Private>;
    MultiOptions options;
    options.workers=2;
    auto totals=std::make_unique<Metrics[]>(2);
    auto result=run_workers(symbols,options,[&](unsigned lane,auto ids,RiskLane& risk) {
        struct Abort {Session& run;~Abort(){if (std::uncaught_exceptions()) {run.stop=true;run.kill.fail();}}} abort{run};
        profile::pin(lane+1);
        net::Context ctx;
        auto worker=std::make_unique<Worker>(run,lane);
        auto& w=*worker;
        std::vector<std::unique_ptr<F>> feeds;
        auto pump=[&](auto duration) {ctx.io.restart();ctx.io.run_for(duration);};
        for (auto id:ids) {
            const auto& m=symbols[id].market;
            Https http(m);
            auto r=PublicApi(m,http).rules();
            feeds.push_back(std::make_unique<F>(ctx,run,w,risk,id,m,r));
        }
        auto deadline=Timer::now()+60s;
        for (auto& f:feeds) f->group.start(deadline+700s);
        while (!run.stop && run.ready<(Private?56:48)) {
            if (Timer::now()>deadline) throw ApiError("subscription timeout");
            pump(1ms);
            for (auto& f:feeds) f->service();
        }
        if (run.stop) throw ApiError("startup interrupted");
        for (auto& f:feeds) {
            f->e.observing=true;
            f->e.minutes=&w.minutes;
        }
        if (++run.armed==2) {
            control("/start");
            run.start=ns();
        }
        while (!run.start && !run.stop) std::this_thread::sleep_for(100us);
        auto start=Timer::now();
        auto before=cpu();
        w.minutes.start(start+20ms);
        std::exception_ptr failure;
        try {
            while (!run.stop && w.ends!=ids.size()*6) {
                auto now=Timer::now();
                w.minutes.advance(now);
                bool stable=now>start+500ms;
                auto io=[&]{if constexpr (Private) pump(200us);else pump(10ms);};
                if (stable) count(w.network,io); else io();
                for (auto& f:feeds) {
                    if (stable) {
                        count(w.service,[&]{f->service(true);});
                        count(w.work,[&]{f->tick();});
                    } else {f->service();f->tick();}
                }
            }
            for (auto& f:feeds) if (f->group.failure) std::rethrow_exception(f->group.failure);
        } catch (...) {failure=std::current_exception();run.stop=true;run.kill.fail();}
        auto finish=Timer::now();
        double used=cpu()-before;
        w.minutes.finish(finish);
        for (auto& f:feeds) {
            f->e.minutes=nullptr;
            f->e.stopping=true;
            if constexpr (Private) f->port.closing();
            f->e.tick(Timer::now());
        }
        if constexpr (Private) {
            auto until=Timer::now()+3s;
            while (Timer::now()<until && std::any_of(feeds.begin(),feeds.end(),
                   [](auto& f){return f->port.pending();})) {
                pump(2ms);
                for (auto& f:feeds) f->e.tick(Timer::now());
            }
        }
        for (auto& f:feeds) f->group.stop();
        ctx.io.restart();
        ctx.io.run();
        auto key=std::to_string(lane);
        w.quotes.save(key+".dtquote");
        std::ofstream file(key+".writes",std::ios::binary);
        file.exceptions(std::ios::failbit|std::ios::badbit);
        auto total=std::make_unique<Metrics>();
        unsigned active=0,parents=0;
        std::uint64_t denials=0;
        for (auto& f:feeds) {
            if constexpr (Private) {
                f->port.cleanup();
                f->e.tick(Timer::now());
                f->save(file);
                denials+=f->port.writes().denials;
                active+=f->e.d.active;
                parents+=f->e.parents.all().size();
            }
            total->merge(f->stats);
        }
        file.close();
        double elapsed=ns(finish)*1e-9-ns(start)*1e-9;
        std::osyncstream out(std::cout);
        totals[lane].merge(*total);
        total->print(out,key);
        out<<"WORKER lane="<<lane<<" seconds="<<elapsed<<" cpu_s="<<used<<" frames="<<w.frames
            <<" lost="<<w.quotes.lost<<" allocations="<<w.work.calls+w.network.calls
            <<" service_new="<<w.service.calls<<" service_bytes="<<w.service.bytes
            <<" launches="<<w.launches<<" launch_new="<<w.launch_new
            <<" launch_min="<<w.launch_min<<" launch_max="<<w.launch_max
            <<" io_new="<<w.network.calls<<" io_bytes="<<w.network.bytes<<" active="<<active
            <<" token_denials="<<denials<<" parents="<<parents<<" gaps="<<w.gaps<<" recoveries="<<w.recoveries
            <<" recovery_ns="<<w.recovery_ns<<'\n';
        if (failure) {
            try {std::rethrow_exception(failure);}
            catch (const std::exception& ex) {out<<"ABORT "<<ex.what()<<'\n';throw;}
        }
        if (active || run.stop || w.quotes.lost) throw ApiError("unclean session");
    });
    totals[0].merge(totals[1]);
    totals[0].print(std::cout,"ALL");
    std::cout<<"RISK admitted="<<result.reservations<<" closed="<<result.closed
        <<" charged="<<result.charged<<'\n';
    if (result.reservations!=result.closed) throw ApiError("unsettled reservations");
}
}
int main(int argc,char** argv) try {
    using namespace lab;
    std::signal(SIGPIPE,SIG_IGN);
    profile::pin(0);
    Args args(argc,argv);
    auto host=args.get("--host","127.0.0.1");
    auto cert=args.get("--cert","missing");
    net::configure(host,args.num("--port",0,65535,1),cert.data());
    if (args.num("--probe",0,1)) {args.finish();control("/probe");return 0;}
    if (args.num("--stop",0,1)) {args.finish();control("/stop");return 0;}
    Session session(args);
    std::vector<Symbol> products;
    for (auto base:bases) products.push_back({Market(Venue::okx_swap,std::string(base))});
    char folder[]="session-XXXXXX";
    if (!::mkdtemp(folder)) throw ApiError("create session directory");
    std::cout<<"SESSION "<<folder<<" tokens="<<execution::tokens
             <<" refill_ms="<<Tokens::cooldown.count()<<std::endl;
    std::filesystem::current_path(folder);
    if (session.load.mode=="read") execute<false>(session,products);
    else execute<true>(session,products);
    return 0;
} catch (const std::exception& ex) {
    std::cerr<<"FAIL "<<ex.what()<<'\n';
    return 1;
}
