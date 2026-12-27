#include "dualtrade/gateway.hpp"
#include "dualtrade/matching.hpp"
#include "dualtrade/journal.hpp"
#include "adapters/sessions.hpp"
#include "runtime/strategy_run.hpp"
#include <dualtrade/execution.hpp>
#include <dualtrade/connection_context.hpp>
#if defined(DT_LIMITS_LOOPBACK) || defined(DT_CONTEXT_LOOPBACK) || !defined(DT_LIMITS_PRODUCTION) || !defined(DT_CONTEXT_PRODUCTION)
#error "The CLI requires production policies"
#endif
#include "runtime/affinity.hpp"
#include "dualtrade/runner.hpp"
#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <future>
#include <iostream>
#include <stdexcept>
#include <syncstream>

namespace {
using namespace dt;
using namespace std::chrono;
using namespace std::string_view_literals;
static_assert(execution::interval==safety::interval && execution::working==safety::working &&
              execution::pool==safety::pool && execution::process_cap==safety::process_cap &&
              execution::position_cap==safety::position_cap && execution::capital==safety::process_cap &&
              execution::active==safety::working && execution::tokens==safety::single &&
              execution::token_capacity==safety::single && execution::refill==safety::period &&
              execution::priority && execution::merge);
int count_arg(std::string_view s) {
    int n = 0;
    const auto end = s.data() + s.size();
    auto result = std::from_chars(s.data(), end, n);
    if (result.ec != std::errc{} || result.ptr != end || n < 1 || n > 1000000)
        throw std::invalid_argument("count must be 1..1000000");
    return n;
}

std::vector<int> cpu_list(std::string_view text) {
    std::vector<int> cpus;
    for (;;) {
        auto part=text.substr(0,text.find(','));
        int cpu{};
        auto end=part.data()+part.size();
        auto parsed=std::from_chars(part.data(),end,cpu);
        if (parsed.ec!=std::errc{} || parsed.ptr!=end || cpu<0 || part.front()=='-')
            throw std::invalid_argument("invalid CPU list");
        if (cpus.size()>=max_symbols) throw std::invalid_argument("too many CPUs");
        cpus.push_back(cpu);
        if (part.size()==text.size()) return cpus;
        text.remove_prefix(part.size()+1);
    }
}

void probe(const Market& m, int count,unsigned sources) {
    Https session(m);
    PublicApi api(m, session);
    auto start = Clock::now();
    auto rules = api.rules();
    auto offset = api.clock_offset();
    auto book = api.quote();
    auto rest = duration_cast<milliseconds>(Clock::now() - start).count();
    int received = 0;
    Quote last;
    stream(m, [&](const Quote& q) {
        last = q;
        return ++received < count;
    },2,sources);
    std::osyncstream(std::cout) << "PASS " << name(m.venue) << " " << m.symbol
        << " tick=" << format(rules.tick) << " step=" << format(rules.step)
        << " unit=" << format(rules.contract) << " minSize=" << format(rules.min_qty)
        << " minNotional=" << format(rules.min_notional)
        << " offset_ms=" << offset << " rest_ms=" << rest << " rest_bid=" << format(book.bid)
        << " ws_frames=" << received << " seq=" << last.sequence << " ws_bid=" << format(last.bid)
        << " ws_ask=" << format(last.ask) << '\n';
}

void depth_feed(const Market& m, int count,unsigned sources) {
    int frames = 0, trades = 0, snapshots = 0;
    sessions(m).feed(m, {
        [&](const DepthBook& book, BookEvent event) {
            bool snapshot = event == BookEvent::snapshot;
            snapshots += snapshot;
            auto q = book.top();
            std::osyncstream out(std::cout);
            out << (snapshot ? "SNAPSHOT " : "DEPTH ") << m.symbol << " ts=" << book.timestamp()
                << " seq=" << q.sequence << " levels=" << book.levels(Side::buy).size()
                << '/' << book.levels(Side::sell).size() << " bid=" << format(q.bid) << '@'
                << format(q.bid_size) << " ask=" << format(q.ask) << '@' << format(q.ask_size) << '\n';
            return ++frames < count;
        },
        [&](const Trade& t) {
            ++trades;
            std::osyncstream(std::cout) << "TRADE " << m.symbol << " ts=" << t.timestamp
                << " id=" << t.id << (t.taker==Side::buy ? " buy " : " sell ")
                << format(t.price) << '@' << format(t.size) << '\n';
        }, {},sources
    }, 3);
    std::osyncstream(std::cout) << "FEED " << name(m.venue) << " frames=" << frames
        << " snapshots=" << snapshots << " trades=" << trades << '\n';
}

void paper_depth(const Market& m, const Rules& rules, int count, bool sweep) {
    MatchingEngine sim(m, rules);
    Order order;
    int frames = 0, trades = 0;
    sessions(m).feed(m, {
        [&](const DepthBook& book, BookEvent event) {
            sim.on_book(book, event);
            if (!frames) {
                auto quote = book.top();
                order = sample_order(m, rules, quote);
                if (sweep) {
                    order.price = quote.ask;
                    sim.ioc(book, order);
                } else {
                    order.price = quote.bid;
                    sim.post(book, order, now_ms());
                }
            }
            return ++frames < count;
        },
        [&](const Trade& t) { ++trades; sim.on_trade(t); },
        [&] { sim.disconnect(); }
    }, 3);
    auto state = sim.cancel(order.id);
    for (const auto& f : sim.fills())
        std::osyncstream(std::cout) << "PAPER_FILL " << m.symbol << (f.maker ? " maker " : " taker ")
            << format(f.price) << '@' << format(f.size) << " ts=" << f.timestamp << '\n';
    std::osyncstream(std::cout) << "PAPER " << name(m.venue) << " " << m.symbol
        << " frames=" << frames << " trades=" << trades << " buy=" << format(order.price)
        << " size=" << format(order.size) << " filled=" << format(state.filled)
        << " final=" << name(state.state) << '\n';
}

void paper(const Market& m, int count) {
    Https session(m);
    PublicApi api(m, session);
    auto rules = api.rules();
    if (sessions(m).feed) return paper_depth(m, rules, count, false);
    Order order;
    Report report;
    int frames = 0;
    stream(m, [&](const Quote& q) {
        if (!frames) {
            order = sample_order(m, rules, q);
            order.price = q.bid;
            check_order(m, order, rules, q);
            report = {State::live, 0};
        } else {
            report = paper_match(order, report, q);
        }
        return ++frames < count;
    });
    if (!terminal(report.state)) report.state = State::canceled;
    std::osyncstream(std::cout) << "PAPER " << name(m.venue) << " " << m.symbol
        << " frames=" << frames << " buy=" << format(order.price) << " size=" << format(order.size)
        << " filled=" << format(report.filled) << " final=" << name(report.state) << '\n';
}

std::string env(const std::string& key) {
#ifdef DT_GUARD_FIXTURES
    const char* value=nullptr;
#else
    auto value = std::getenv(key.c_str());
#endif
    if (!value || !*value) throw std::runtime_error("missing " + key);
    return value;
}

Keys credentials(const Market& market) {
    if (market.live_data()) throw std::invalid_argument("live data cannot use credentials");
    if (!market.supports_trading()) throw std::invalid_argument("trading unsupported");
    const auto& traits=market.traits();
    const std::string prefix(traits.key_prefix);
    return {env(prefix+"KEY"), env(prefix+"SECRET"), traits.passphrase ? env(prefix+"PASSPHRASE") : ""};
}

void list_markets() {
    for (auto v:venues) {
        Market m(v);
        const auto handlers=sessions(m);
        std::cout << m.traits().name << " product=" << (m.perpetual() ? "perpetual" : "spot")
                  << " bbo=1 rest=" << m.supports_trading() << " pending=" << bool(m.adapter().pending)
                  << " depth=" << bool(handlers.feed) << " watch=" << bool(handlers.watch)
                  << " ws_cycle=" << bool(handlers.cycle) << " prefix=" << m.traits().key_prefix
                  << " passphrase=" << m.traits().passphrase << '\n';
    }
}

void require_session(std::string_view selector, std::string_view cmd) {
    std::string allowed;
    for (auto v:venues) {
        Market m(v);
        const auto s=sessions(m);
        const bool supports=cmd=="run" ? bool(s.strategy) : cmd=="ws-cycle" ? bool(s.cycle)
                           : cmd=="watch" ? bool(s.watch) : bool(s.feed);
        if (!supports) continue;
        if (selector==m.traits().name) return;
        if (!allowed.empty()) allowed+=" or ";
        allowed+=m.traits().name;
    }
    throw std::invalid_argument("select "+allowed+" for "+std::string(cmd));
}

void watch(const Market& m, int seconds_to_run) {
    auto keys = credentials(m);
    Https session(m);
    Gateway gateway({m, session}, keys);
    gateway.authenticate();
    auto print = [&](const ManagedOrder& entry) {
        std::cout << "ORDER " << m.symbol << " id=" << entry.order.id << " status=" << name(entry.report.state)
                  << " filled=" << format(entry.report.filled) << std::endl;
    };
    auto sync = [&] {
        gateway.sync_orders(print);
        std::cout << "WATCH " << m.symbol << " ready active=" << gateway.orders().active_size() << std::endl;
    };
    sessions(m).watch(m, keys, gateway.orders(), seconds(seconds_to_run), sync, print, 3);
    std::cout << "WATCH " << m.symbol << " final active=" << gateway.orders().active_size() << std::endl;
}

void demo(const Market& m, std::string_view cmd, Order order) {
    auto keys = credentials(m);
    Https session(m);
    PublicApi api(m, session);
    Gateway gateway(api, std::move(keys));
    if (cmd=="snapshot") {
        const auto snapshot=gateway.account_snapshot();
        std::osyncstream(std::cout) << "SNAPSHOT " << m.traits().name << " " << m.symbol
            << " assets=" << snapshot.balances.size() << " position_rows=" << snapshot.positions.size()
            << " window_ms=" << duration_cast<milliseconds>(snapshot.completed-snapshot.started).count() << '\n';
        return;
    }
    if (cmd == "account") {
        gateway.authenticate();
        std::osyncstream(std::cout) << "AUTH OK " << name(m.venue) << '\n';
        return;
    }
    Journal journal(m);
    if (cmd=="recover") {
        const auto checked=gateway.restore(journal);
        std::osyncstream(std::cout) << "RECOVER " << m.traits().name << " " << m.symbol
            << " journal_ids=" << checked << " active=" << gateway.orders().active_size() << '\n';
        return;
    }
    Report report;
    if (cmd == "query" || cmd == "cancel") {
        check_id(order.id);
        report = cmd == "cancel" ? gateway.cancel(order) : gateway.query(order);
    } else {
        auto rules = gateway.prepare();
        if (cmd == "cycle") order.id = journal.reserve(1).front();
        auto quote = api.quote();
        if (cmd == "cycle") order = sample_order(m, rules, quote, order.id);
        check_order(m, order, rules, quote);
        std::cout << "DEMO " << m.symbol << " id=" << order.id << " side="
                  << (order.side == Side::buy ? "buy" : "sell") << " px=" << format(order.price)
                  << " size=" << format(order.size) << std::endl;
        if (cmd != "cycle") journal.record(std::string(order.id), "intent");
        report = cmd == "cycle" ? gateway.cycle(order, quote) : gateway.place(order, quote);
    }
    std::cout << name(m.venue) << " id=" << order.id << " status=" << name(report.state)
              << " filled=" << format(report.filled) << std::endl;
    if (cmd != "query") journal.record(std::string(order.id), name(report.state), report.filled);
    if (report.state == State::unknown || report.state == State::rejected ||
        ((cmd == "cycle" || cmd == "cancel") && (report.state != State::canceled || report.filled)))
        throw std::runtime_error("inspect demo order and any position before proceeding");
}

template<class F>
int run_markets(std::string_view selector, const std::string& base, F task,bool live=false) {
    std::vector<std::future<bool>> jobs;
    for (auto v : venues) {
        if (selector != "all" && name(v) != selector) continue;
        jobs.push_back(std::async(std::launch::async, [=] {
            try {
                Market m(v, base);
                task(live ? m.public_feed() : m);
                return true;
            } catch (const std::exception& e) {
                std::osyncstream(std::cerr) << "FAIL " << name(v) << " " << e.what() << '\n';
                return false;
            }
        }));
    }
    if (jobs.empty()) throw std::invalid_argument("unknown market");
    int code = 0;
    for (auto& job : jobs) if (!job.get()) code = 1;
    return code;
}
} // namespace

#ifdef DT_GUARD_FIXTURES
// Negative parser fixtures never inherit secrets or use a submission CLI.
int main() try {
    std::vector<std::string> input{"guard"};
    for (std::string token;std::getline(std::cin,token);) input.push_back(token);
    std::vector<char*> args;
    for (auto& s:input) args.push_back(s.data());
    int argc=int(args.size());
    args.push_back(nullptr);
    auto argv=args.data();
#else
int main(int argc, char** argv) try {
#endif
    const std::string_view cmd = argc >= 2 ? argv[1] : "";
    bool live=false,request_demo=false,shadow=false;
    int keep=2;
    for (int i=2;i<argc;++i) {
        std::string_view arg=argv[i];
        if (arg=="--live-data") {
            if (live) throw std::invalid_argument("duplicate --live-data");
            live=true;
        } else {
            if (arg=="--submit-demo") request_demo=true;
            if (arg=="--shadow") shadow=true;
            argv[keep++]=argv[i];
        }
    }
    if (cmd=="replay-strategy") {
        if (live || request_demo || shadow || argc!=5 || argv[3]!="--strategy"sv)
            throw std::invalid_argument("replay-strategy FILE --strategy NAME");
        strategy::replay(argv[2],argv[4],std::cout);
        return 0;
    }
    if (cmd=="run") {
        strategy::Options o;
        o.lanes.seconds=60;
        o.lanes.shadow=shadow;
        o.lanes.split_credit=true;
        argc=keep;
        if (argc<5) throw std::invalid_argument("run MARKET SYMBOLS --strategy NAME MODE");
        require_session(argv[2],"run");
        std::vector<std::string_view> used;
        for (int i=4;i<argc;++i) {
            std::string_view key=argv[i];
            auto value=[&]() -> std::string_view {
                if (++i==argc) throw std::invalid_argument("missing run value");
                return argv[i];
            };
            if (key=="--param") {
                auto kv=value();
                auto eq=kv.find('=');
                if (eq==kv.npos || !eq) throw std::invalid_argument("expected key=value");
                key=kv.substr(0,eq);
                auto v=kv.substr(eq+1);
                auto flag=[&]{
                    if (v!="1" && v!="0") throw std::invalid_argument("expected 0 or 1");
                    return v=="1";
                };
                auto& p=o.params;
                if (key=="levels") p.levels=count_arg(v);
                else if (key=="incremental") p.incremental=flag();
                else if (key=="budget_ns") p.budget_ns=count_arg(v);
                else if (key=="pool") p.pool=count_arg(v);
                else if (key=="qty") p.quantity=decimal(v);
                else if (key=="limit") p.limit=decimal(v);
                else if (key=="display") p.display=decimal(v);
                else if (key=="duration_ms") p.duration_ms=count_arg(v);
                else if (key=="slices") p.slices=count_arg(v);
                else if (key=="ticks") p.ticks=count_arg(v);
                else if (key=="side" && (v=="buy" || v=="sell")) p.side=v=="buy" ? Side::buy : Side::sell;
                else if (key=="algo" && (v=="twap" || v=="iceberg"))
                    p.algo=v=="twap" ? strategy::Algorithm::twap : strategy::Algorithm::iceberg;
                else if (key=="sweep") p.sweep=flag();
                else if (key=="cancel_on_stale") p.cancel_on_stale=flag();
                else throw std::invalid_argument("unknown strategy parameter");
            } else if (key=="--strategy") o.strategy=value();
            else if (key=="--warm-us") o.warm_us=count_arg(value());
            else if (key=="--full-depth") o.full_depth=true;
            else if (key=="--record") o.record=value();
            else if (key=="--control" && value()=="stdin") o.control=true;
            else if (key=="--paper") o.paper=true;
            else if (key=="--shadow" || key=="--submit-demo") {}
            else if (key=="--workers") o.lanes.workers=count_arg(value());
            else if (key=="--cpus") o.lanes.cpus=cpu_list(value());
            else if (key=="--seconds") o.lanes.seconds=count_arg(value());
            else if (key=="--dual") o.lanes.sources=2;
            else throw std::invalid_argument("unknown run option");
            if (std::find(used.begin(),used.end(),key)!=used.end()) throw std::invalid_argument("duplicate run option");
            used.push_back(key);
        }
        if (int(shadow)+o.paper+request_demo!=1 || (request_demo && live))
            throw std::invalid_argument("select one isolated execution mode");
        if (o.strategy.empty() || o.params.levels>DepthBook::capacity || o.params.pool>safety::pool ||
            o.params.slices>safety::children) throw std::invalid_argument("invalid strategy options");
        std::vector<Symbol> symbols;
        std::string_view bases=argv[3];
        for (;;) {
            auto base=bases.substr(0,bases.find(','));
            auto m=Exchanges::make(argv[2],std::string(base));
            symbols.push_back({live ? m.public_feed() : m});
            if (symbols.size()>max_symbols) throw std::invalid_argument("too many symbols");
            if (bases.size()==base.size()) break;
            bases.remove_prefix(base.size()+1);
        }
        if (request_demo) {
            auto keys=credentials(symbols.front().market);
            strategy::run(symbols,o,&keys);
        } else strategy::run(symbols,o,nullptr);
        return 0;
    }
    if (shadow && (request_demo || cmd!="multi"))
        throw std::invalid_argument("--shadow requires public multi");
    if (live) {
        if (request_demo || (cmd!="probe" && cmd!="feed" && cmd!="paper" && cmd!="sweep" && cmd!="multi"))
            throw std::invalid_argument("--live-data is public only");
        argc=keep;
        argv[argc]=nullptr;
        std::cout<<"DATA live public read-only\n";
    }
    if (cmd=="markets" && argc==2) { list_markets(); return 0; }
    if (cmd=="multi") {
        if (argc<5) throw std::invalid_argument("multi MARKET BASE[,BASE...] WORKERS [COUNT] [--pin|--cpus LIST] [--dual|--dual-first] [--shadow [--seconds N] | --submit-demo]");
        require_session(argv[2],"ws-cycle");
        MultiOptions options;
        options.workers=count_arg(argv[4]);
        bool submit=argv[argc-1]=="--submit-demo"sv;
        if (submit) --argc;
        int next=5;
        bool counted=false;
        if (next<argc && !std::string_view(argv[next]).starts_with("--")) {
            if (submit) throw std::invalid_argument("tick count is public-only");
            options.ticks=count_arg(argv[next++]);
            counted=true;
        }
        for (;next<argc;++next) {
            if (argv[next]=="--shadow"sv && !options.shadow) options.shadow=true;
            else if (argv[next]=="--seconds"sv && !options.seconds && shadow && !counted) {
                if (++next>=argc) throw std::invalid_argument("missing --seconds value");
                options.seconds=count_arg(argv[next]);
            } else if (argv[next]=="--sample-frames"sv && shadow && live && !options.sample_frames)
                options.sample_frames=true;
            else if (argv[next]=="--pin"sv && !options.pin) options.pin=true;
            else if (!options.pin && (argv[next]=="--cpus"sv || std::string_view(argv[next]).starts_with("--cpus="))) {
                std::string_view arg=argv[next];
                if (arg=="--cpus") {
                    if (++next>=argc) throw std::invalid_argument("missing CPU list");
                    arg=argv[next];
                } else arg.remove_prefix(7);
                options.cpus=cpu_list(arg);
                options.pin=true;
            }
            else if ((argv[next]=="--dual"sv || argv[next]=="--dual-first"sv) && options.sources==1) {
                options.sources=2;
            }
            else throw std::invalid_argument("unknown or duplicate multi option");
        }
        std::vector<Symbol> symbols;
        std::string_view list=argv[3];
        for (;;) {
            auto token=list.substr(0,list.find(','));
            auto split=token.find(':');
            auto weight=split==token.npos ? 1u : unsigned(count_arg(token.substr(split+1)));
            auto m=Exchanges::make(argv[2],std::string(token.substr(0,split)));
            symbols.push_back({live ? m.public_feed() : m,weight});
            if (symbols.size()>max_symbols) throw std::invalid_argument("too many symbols");
            if (token.size()==list.size()) break;
            list.remove_prefix(token.size()+1);
        }
        if (submit) {
            auto keys=credentials(symbols.front().market);
            run_multi(symbols,options,&keys);
        } else run_multi(symbols,options);
        return 0;
    }
    unsigned sources=1;
    if ((cmd=="probe" || cmd=="feed") && argc>2) {
        int last=argc-1;
        if (argv[last]=="--dual"sv || (cmd!="feed" && argv[last]=="--dual-first"sv)) {
            if (last<3) throw std::invalid_argument("select okx-spot or okx-swap");
            require_session(argv[2],cmd);
            sources=2;
            --argc;
        }
    }
    if (cmd == "ws-cycle") {
        if (argc<5 || argv[argc-1] != "--submit-demo"sv)
            throw std::invalid_argument("ws-cycle requires MARKET BASE [COUNT] --submit-demo");
        require_session(argv[2],cmd);
        int next=4;
        const int n=next<argc-1 && !std::string_view(argv[next]).starts_with("--")
            ? count_arg(argv[next++]) : 1;
        if (n > 20) throw std::invalid_argument("demo cycle count limited to 20");
        WsLoopOptions loop;
        for (;next<argc-1;++next) {
            const std::string_view opt=argv[next];
            if ((opt=="--dual" || opt=="--dual-first") && sources==1) sources=2;
            else if (opt=="--busy-poll" && !loop.busy_poll) loop.busy_poll=true;
            else if (opt=="--warm-us" && !loop.warm_us) {
                if (++next>=argc-1) throw std::invalid_argument("missing --warm-us interval");
                loop.warm_us=count_arg(argv[next]);
            } else throw std::invalid_argument("unknown or duplicate ws-cycle option");
        }
        if (loop.busy_poll) profile::require_pinned();
        return run_markets(argv[2], argv[3], [n,sources,loop](const Market& m) {
            sessions(m).cycle(m, credentials(m), n,sources,loop);
        });
    }
    if ((cmd == "feed" || cmd == "sweep" || cmd == "watch") && argc >= 3 && argc <= 5) {
        require_session(argv[2],cmd);
        int n = argc == 5 ? count_arg(argv[4]) : (cmd == "watch" ? 30 : cmd == "sweep" ? 1 : 20);
        return run_markets(argv[2], argc >= 4 ? argv[3] : "BTC", [=](const Market& m) {
            if (cmd == "feed") return depth_feed(m,n,sources);
            if (cmd == "watch") return watch(m, n);
            Https session(m);
            paper_depth(m, PublicApi(m, session).rules(), n, true);
        },live);
    }
    if (argc <= 5 && (cmd == "probe" || cmd == "paper")) {
        int count = argc == 5 ? count_arg(argv[4]) : 3;
        return run_markets(argc >= 3 ? argv[2] : "all", argc >= 4 ? argv[3] : "BTC",
            [=](const Market& m) { if (cmd=="paper") paper(m,count); else probe(m,count,sources); },live);
    }
    if (cmd == "account" && argc == 3)
        return run_markets(argv[2], "BTC", [](const Market& m) { demo(m, "account", {}); });
    if (cmd=="snapshot" && argc==4 && argv[2]!="all"sv)
        return run_markets(argv[2],argv[3],[](const Market& m) { demo(m,"snapshot",{}); });
    if (cmd=="recover" && argc==4 && argv[2]!="all"sv)
        return run_markets(argv[2],argv[3],[](const Market& m) { demo(m,"recover",{}); });
    if (argc >= 5 && argv[2] != "all"sv) {
        Order order;
        const bool confirm = argv[argc-1] == "--submit-demo"sv;
        if ((cmd == "query" && argc == 5) || (cmd == "cancel" && argc == 6 && confirm)) {
            order.id = argv[4];
            check_id(order.id);
        } else if (cmd == "place" && confirm && (argc == 8 || (argc == 9 && argv[7] == "--reduce-only"sv))) {
            if (argv[4] != "buy"sv && argv[4] != "sell"sv) throw std::invalid_argument("expected buy or sell");
            order = {new_id(), argv[4] == "buy"sv ? Side::buy : Side::sell,
                     decimal(argv[5]), decimal(argv[6]), argc == 9};
        } else if (cmd != "cycle" || argc != 5 || !confirm) {
            throw std::invalid_argument("invalid arguments or missing --submit-demo");
        }
        return run_markets(argv[2], argv[3], [=](const Market& m) { demo(m, cmd, order); });
    }
    std::cerr << "dualtrade markets\n"
        "optional --live-data for public probe/feed/paper/sweep/multi and run (--shadow or --paper only)\n"
        "dualtrade run MARKET SYMBOLS --strategy NAME [--param k=v]... (--shadow | --paper | --submit-demo)\n"
        "    [--live-data] [--dual] [--workers N] [--cpus LIST] [--seconds N] [--record DIR]\n"
        "    [--control stdin] [--full-depth] [--warm-us N]\n"
        "dualtrade replay-strategy FILE --strategy NAME\n"
        "dualtrade multi MARKET BASE[:WEIGHT][,BASE...] WORKERS [COUNT] [--pin|--cpus LIST] [--dual|--dual-first] [--shadow [--seconds N] | --submit-demo]\n"
        "dualtrade probe|paper [all|MARKET] [BASE] [COUNT]\n"
        "dualtrade feed|sweep MARKET [BASE] [DEPTH_COUNT]\n"
        "dualtrade watch MARKET [BASE] [SECONDS]\n"
        "dualtrade account all|MARKET\n"
        "dualtrade snapshot MARKET BASE\n"
        "dualtrade recover MARKET BASE\n"
        "dualtrade cycle MARKET BASE --submit-demo\n"
        "dualtrade ws-cycle MARKET BASE [COUNT] [--dual|--dual-first] [--busy-poll] [--warm-us N] --submit-demo\n"
        "dualtrade place MARKET BASE buy|sell PRICE SIZE [--reduce-only] --submit-demo\n"
        "dualtrade query MARKET BASE ID\n"
        "dualtrade cancel MARKET BASE ID --submit-demo\n"
        "Run dualtrade markets to list supported operations.\n";
    return 2;
} catch (const std::exception& e) {
    std::cerr << "error: " << e.what() << '\n';
    return 1;
}
