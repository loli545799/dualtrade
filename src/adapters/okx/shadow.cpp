#include "shadow.hpp"
#include "dualtrade/builtin.hpp"
#include "okx_group.hpp"
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <syncstream>
#include <unistd.h>

namespace dt::profile {
namespace {
using namespace okstream;
using Time=Clock::time_point;
using Stats=ShadowStats;

// Connections share an IP budget, including across execution threads.
// Reserve only at launch time so a delayed timer cannot cause a catch-up burst.
struct Session {
    std::mutex mutex;
    Time next_request{};
    std::atomic<unsigned> ready{};
    std::atomic<bool> abort{};
    std::atomic<Time> start{Time::max()};
    const unsigned expected;
    explicit Session(unsigned count):expected(count) {}
    bool launch() {
        std::lock_guard lock(mutex);
        auto now=Clock::now();
        if (now<next_request || abort.load()) return false;
        next_request=now+450ms;
        return true;
    }
    void connected() {
        if (++ready==expected) start.store(Clock::now()+1s);
    }
};

std::uint64_t cpu_ticks() {
    std::ifstream file("/proc/thread-self/stat");
    std::string line;
    std::getline(file,line);
    std::istringstream fields(line.substr(line.rfind(')')+2));
    std::string skip;
    for (unsigned i=3;i<14;++i) fields>>skip;
    std::uint64_t user{},kernel{};
    if (!(fields>>user>>kernel)) throw ApiError("cannot sample thread CPU");
    return user+kernel;
}

struct Window {
    Time start=Time::max(),stop=Time::max(),prior=Clock::now();
    bool active(Time t) const {return t>=start && t<stop;}
};

struct Feed {
    const Market& market;
    Stats& stats;
    ShadowPath path;
    Group sockets;
    unsigned captured{};
    std::array<boost::static_string<512>,64> frames;
    std::array<bool,4> seen{};
    std::uint64_t buffered_start{};

    Feed(Context& ctx,Session& session,Window& window,const Market& m,const Rules& rules,
         const MultiOptions& opts,Stats& data)
         :market(m),stats(data),path(m,rules,opts.sources,data),sockets(ctx,m) {
        for (unsigned i=0;i<opts.sources;++i) {
            for (unsigned kind=0;kind<2;++kind) {
                sockets.add(m.ws_path(),kind ? subscribe(m,"books") : m.subscription(),
                    [this,i,kind,&session,&window,&opts](auto msg,Time t0){
                        bool timed=window.active(t0);
                        auto status=kind ? path.depth(i,msg,t0,window.start,window.stop)
                                         : path.quote(i,msg,t0,window.prior,timed);
                        if (status==WireStatus::malformed) {
                            std::osyncstream(std::cerr)<<"REJECT "<<market.symbol<<" source="<<i
                                <<" channel="<<(kind ? "books" : "bbo-tbt")<<" prefix="<<msg.substr(0,180)<<'\n';
                            return Flow::malformed;
                        }
                        if (status==WireStatus::ok) {
                            auto& ready=seen[2*i+kind];
                            if (!ready) {ready=true;session.connected();}
                            if (opts.sample_frames && !i && !kind && captured<frames.size() &&
                                msg.size()<=frames.front().capacity())
                                frames[captured++].assign(msg.data(),msg.size());
                        }
                        window.prior=Clock::now();
                        return Flow::more;
                    });
            }
        }
        // A broken channel invalidates a comparison. Do not resubscribe
        // through a rate limit, or silently sample a degraded session.
        sockets.after_stop=[&session](auto error){if (error) session.abort=true;};
    }
    void begin() {
        path.bbo.stats={};
        path.books.stats={};
        buffered_start=path.books.buffered();
    }
    void report(unsigned lane,double seconds) const {
        std::osyncstream out(std::cout);
        auto n=stats.dist[Stats::total].count(),depth=stats.dist[Stats::depth_total].count();
        out<<"SYMBOL "<<market.symbol<<" worker="<<lane<<" seconds="<<seconds<<" ticks="<<n
           <<" bbo_hz="<<(seconds>0 ? n/seconds : 0)<<" books="<<depth
           <<" book_hz="<<(seconds>0 ? depth/seconds : 0)
           <<" buffered="<<path.bbo.buffered()<<" book_buffered="<<path.books.buffered()-buffered_start
           <<" gaps="<<stats.gaps<<" reconnects=0 failed="<<bool(sockets.failure)<<'\n';
        if (path.bbo.sources()==2) {
            path.bbo.stats.print(out,market.symbol,"bbo-tbt");
            path.books.stats.print(out,market.symbol,"books");
        }
        stats.print(out,market.symbol);
        for (unsigned i=0;i<captured;++i) out<<"SAMPLE "<<frames[i]<<'\n';
    }
};

void observe(unsigned lane,std::span<const unsigned> ids,Session& session,
             std::span<const Symbol> symbols,const MultiOptions& opts,std::span<Stats> stats) {
    Context ctx;
    Window window;
    std::vector<std::unique_ptr<Feed>> feeds;
    std::vector<std::pair<Group*,Channel*>> channels;
    for (auto i:ids) {
        auto& market=symbols[i].market;
        if (session.abort) return;
        Https http(market);
        auto rules=PublicApi(market,http).rules();
        auto& f=*feeds.emplace_back(std::make_unique<Feed>(ctx,session,window,market,rules,opts,stats[i]));
        for (auto& ch:f.sockets.channels) channels.emplace_back(&f.sockets,ch.get());
    }
    auto startup=Clock::now()+seconds(45+session.expected);
    std::size_t next=0;
    std::uint64_t before{},after{};
    bool running=false,complete=false;
    asio::steady_timer timer(ctx.io);
    std::function<void(beast::error_code)> check;
    check=[&](beast::error_code error){
        auto now=Clock::now();
        if (error || session.abort) {
            for (auto& f:feeds) f->sockets.stop();
            return;
        }
        if (!running) {
            if (now>=startup) throw ApiError("shadow subscriptions not ready");
            if (next<channels.size() && session.launch()) {
                auto [group,ch]=channels[next++];
                group->launch(*ch);
            }
            auto start=session.start.load();
            if (now>=start) {
                for (auto& f:feeds) f->begin();
                window.start=start;
                window.stop=start+seconds(opts.seconds ? opts.seconds : 60);
                before=cpu_ticks();
                running=true;
                std::osyncstream(std::cout)<<"START worker="<<lane<<" tid="<<::gettid()
                    <<" cpu="<<::sched_getcpu()<<" start_ns="<<ns(start.time_since_epoch())<<std::endl;
            } else {
                timer.expires_at(std::min(start,now+25ms));
                timer.async_wait(check);
                return;
            }
        }
        bool counted=!opts.seconds && std::all_of(feeds.begin(),feeds.end(),[&](const auto& f){
            return f->stats.dist[Stats::total].count()>=opts.ticks;
        });
        if (counted || now>=window.stop) {
            if (counted) window.stop=now;
            after=cpu_ticks();
            complete=counted || opts.seconds;
            for (auto& f:feeds) f->sockets.stop();
            return;
        }
        timer.expires_at(std::min(window.stop,now+(opts.seconds ? 250ms : 1ms)));
        timer.async_wait(check);
    };
    check({});
    ctx.io.run();
    double elapsed=running ? duration<double>(std::min(Clock::now(),window.stop)-window.start).count() : 0;
    if (complete && elapsed>0) {
        auto hz=::sysconf(_SC_CLK_TCK);
        std::osyncstream(std::cout)<<"WORKER worker="<<lane<<" seconds="<<elapsed
            <<" cpu_ticks="<<after-before<<" hz="<<hz<<" cpu_pct="<<100.*(after-before)/hz/elapsed<<'\n';
    }
    for (auto& f:feeds) f->report(lane,elapsed);
    for (auto& f:feeds) if (f->sockets.failure) std::rethrow_exception(f->sockets.failure);
    if (!complete && !session.abort) throw ApiError("shadow sample count timed out");
}
} // namespace

void run_shadow(std::span<const Symbol> symbols,const MultiOptions& opts) {
    if (symbols.size()>max_symbols || !opts.shadow) throw std::invalid_argument("invalid shadow options");
    for (const auto& s:symbols) require_okx_session(s.market);
    if (opts.sample_frames) for (auto& s:symbols)
        if (!s.market.live_data()) throw std::invalid_argument("samples require live data");
    Session session(symbols.size()*opts.sources*2);
    std::vector<Stats> stats(symbols.size());
    run_workers(symbols,opts,[&](unsigned lane,auto ids,RiskLane&) {
        try {observe(lane,ids,session,symbols,opts,stats);}
        catch (...) { session.abort=true; throw; }
    });
    if (session.abort) throw ApiError("shadow capture interrupted");
    auto all=std::make_unique<Stats>();
    for (auto& item:stats) all->merge(item);
    all->print(std::cout,"ALL");
    std::cout<<"SHADOW symbols="<<symbols.size()<<" workers="<<opts.workers<<" sources="<<opts.sources
             <<" pinned="<<(opts.pin || !opts.cpus.empty())<<" seconds="<<opts.seconds<<" submitted=0\n";
}
} // namespace dt::profile
