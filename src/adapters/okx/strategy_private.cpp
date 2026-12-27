#include "strategy_private.hpp"
#include "dualtrade/builtin.hpp"
#include <filesystem>
#include <iostream>
#include <syncstream>

namespace dt::strategy {
using namespace std::chrono_literals;
using okstream::SessionClose;
namespace asio=boost::asio;

namespace {
const Keys& checked(const Market& m,const PrivateSetup& setup) {
    if (!m.supports_trading() || !okx(m) || !setup.keys || !setup.helper) throw ApiError("expected OKX demo");
    return *setup.keys;
}
template<class F> auto offload(asio::thread_pool& pool,F fn) {
    std::packaged_task<std::invoke_result_t<F>()> job(std::move(fn));
    auto future=job.get_future();
    asio::post(pool,[work=std::move(job)]() mutable {work();});
    return future;
}
}
struct OkxWsPort::Preparation {
    Https reads;
    Gateway gateway;
    Preparation(const Market& m,const Keys& keys):reads(m),gateway({m,reads},keys) {
        gateway.prepare();
    }
};
okstream::Flow OkxWsPort::receive(std::string_view frame) {
    bool ready=router_->ready();
    try {
        if (router_->try_receive(frame,{})==WireStatus::malformed) return okstream::Flow::malformed;
    } catch (...) {
        for (unsigned i=0;i<router_->failed;++i) {
            auto& f=router_->failures[i];
            auto n=index(f.id);
            if (n<used_) (f.action==Action::cancel ? cancel_errors_ : errors_)[n]=f.code;
        }
        auto error=std::current_exception();
        if (throttled(error)) {limited_=true; throw;}
        // On an ambiguous ACK discard the writer and reconcile before
        // considering any more work, even when the server is reachable.
        group_.fail(*channel_,error);
        return okstream::Flow::more;
    }
    if (!ready && router_->ready()) reconcile();
    return okstream::Flow::more;
}

OkxWsPort::OkxWsPort(const Market& m,Rules r,PrivateSetup setup,okstream::Group& group,unsigned pool)
    :market_(m),setup_(setup),rules_(r),http_(m),gateway_({m,http_},checked(m,setup)),
     gate_(gateway_),journal_(m),group_(group) {
    auto current=gateway_.prepare();
    if (current.inst_id_code<=0 || current!=r) throw ApiError("instrument changed");
    gateway_.sync_orders({});
    if (gateway_.orders().active_size()) throw ApiError("working orders before strategy");
    initial=PositionBook::snapshot(m,gateway_.account_snapshot());
    gateway_.orders().reserve(pool,execution::working);
    gate_.disconnect();
    refresh_at_=Clock::now()+2min;
    auto& ch=group.add("/ws/v5/private",okstream::subscribe(m,"orders"),{},setup.keys);
    channel_=&ch;
    ch.offset_ms=gateway_.clock_offset();
    ch.retries=1;
    ch.opened=[this]{
        router_=std::make_unique<WsOrders>(gateway_,channel_->queue(),[this](bool idle){
            if (idle) group_.write_next(*channel_);
        });
        router_->schedule(places_,cancels_,&setup_.kill);
        router_->trace(trace_);
        channel_->scheduled=router_.get();
    };
    ch.dropped=[this]{
        channel_->scheduled=nullptr;
        gate_.disconnect();
        router_.reset();
        return closing_ ? Merge::gap : Merge::more;
    };
    std::lock_guard guard(setup.journal);
    if (std::filesystem::exists("demo.journal") && !journal_.unresolved().empty())
        throw ApiError("unresolved journal IDs before strategy");
    ids_=journal_.reserve(pool);
    lookup_.reserve(pool);
    for (unsigned i=0;i<pool;++i)
        if (!lookup_.emplace(ids_[i],i).second) throw ApiError("duplicate reservation");
}
OkxWsPort::~OkxWsPort() {
    router_.reset();
    if (!recorded_) try {record();} catch (...) {
        std::osyncstream(std::cerr)<<"UNRESOLVED "<<market_.symbol<<" journal append failed\n";
    }
}
unsigned OkxWsPort::index(std::string_view id) const noexcept {
    auto it=lookup_.find(id);
    return it==lookup_.end() ? used_ : std::min(it->second,used_);
}
std::int64_t OkxWsPort::error(std::string_view id) const noexcept {
    auto i=index(id);
    return i<used_ ? errors_[i] : 0;
}
void OkxWsPort::reconcile() {
    auto batch=gate_.subscribed();
    sync_=offload(*setup_.helper,[m=market_,k=*setup_.keys,offset=gateway_.clock_offset(),
                                 batch=std::move(batch)]() mutable {
        Https reads(m);
        batch.read(m,k,offset,reads);
        return std::move(batch);
    });
}
bool OkxWsPort::service(Time refresh_clock) {
    bool launched=false;
    if (failure_) std::rethrow_exception(failure_);
    if (refresh_.valid() && refresh_.wait_for(0s)==std::future_status::ready) {
        try {
            auto source=refresh_.get();
            if (!gateway_.refresh_from(source->gateway)) throw ApiError("preparation changed or stale");
            channel_->offset_ms=gateway_.clock_offset();
            refresh_at_=Clock::now()+2min;
        } catch (...) {limited_=throttled(std::current_exception());throw;}
    }
    if (!refresh_.valid() && !closing_ && refresh_clock>=refresh_at_) {
        launched=true;
        refresh_=offload(*setup_.helper,[m=market_,keys=*setup_.keys]{
            return std::make_unique<Preparation>(m,keys);
        });
    }
    if (sync_.valid() && sync_.wait_for(0s)==std::future_status::ready) {
        Reconcile batch;
        try {batch=sync_.get();}
        catch (...) {limited_=throttled(std::current_exception());throw;}
        if (gate_.current(batch) && gate_.complete(batch)) {
            for (const auto& o:gateway_.orders().active())
                if (index(o.id)==used_) throw ApiError("unexpected active order");
            deadlines_.fill({});
            if (!opened_) {opened_=true; ++setup_.ready;}
        }
    }
    if (!connected()) return launched;
    auto due=router_->next_deadline();
    gateway_.orders().for_each_active([&](const Order& order) {
        auto i=index(order.id);
        if (i<used_ && deadlines_[i]!=Time{}) due=std::min(due,deadlines_[i]);
    });
    if (Clock::now()>=due)
        group_.fail(*channel_,std::make_exception_ptr(ApiError("order response timeout")));
    return launched;
}
Block OkxWsPort::place(const Order& o,const Quote& q) noexcept {
    auto admitted=Clock::now();
    if (!connected() || closing_ || setup_.kill.load() || !gateway_.preparation_current(admitted))
        return Block::recovering;
    if (used_>=ids_.size() || std::string_view(o.id)!=ids_[used_]) return Block::capacity;
    auto amount=gross(o.price,o.size,rules_.contract);
    auto id=used_+1;
    if (!setup_.risk.admit(setup_.index,amount,admitted,id)) return Block::risk;
    Block result=Block::invalid;
    try {
        result=router_->stage_at(Action::place,o,q,admitted);
        if (result==Block::none) {
            ++used_;
            return Block::none;
        }
    } catch (...) {
        if (find(o.id)) {
            ++used_;
            failure_=std::current_exception();
            return Block::unknown;
        }
    }
    setup_.risk.settle(setup_.index,0,State::rejected,id);
    return result;
}
Block OkxWsPort::cancel(const Order& order) noexcept {
    auto i=index(order.id);
    if (!connected() || i==used_) return Block::recovering;
    try {
        auto result=router_->stage_at(Action::cancel,order,{},Clock::now());
        if (result!=Block::none) return result;
        deadlines_[i]=Clock::now()+WsRequests::timeout;
        return Block::none;
    } catch (...) {
        failure_=std::current_exception();
        return Block::unknown;
    }
}
void OkxWsPort::settle(const Order& order,const Report& result) noexcept {
    auto i=index(order.id);
    if (i==used_) return;
    deadlines_[i]={};
    setup_.risk.settle(setup_.index,gross(order.price,result.filled,rules_.contract),result.state,i+1);
}
bool OkxWsPort::pending() const noexcept {
    return connected() && (router_->waiting() || router_->outstanding() || gateway_.orders().active_size());
}
void OkxWsPort::pump() noexcept {
    if (!connected()) return;
    try {router_->pump();}
    catch (...) {failure_=std::current_exception();}
}
void OkxWsPort::record() {
    std::vector<JournalRecord> rows;
    rows.reserve(ids_.size());
    for (unsigned i=0;i<ids_.size();++i) {
        auto* entry=find(ids_[i]);
        auto final=entry && terminal(entry->report.state);
        rows.push_back({ids_[i],i>=used_ ? "unused" : final ? std::string(name(entry->report.state)) : "unknown",
                        entry ? entry->report.filled : 0});
    }
    std::lock_guard guard(setup_.journal);
    journal_.append(rows);
    recorded_=true;
}
void OkxWsPort::cleanup() {
    if (recorded_) return;
    if (refresh_.valid()) try {refresh_.get();} catch (...) {limited_|=throttled(std::current_exception());}
    if (sync_.valid()) try {sync_.get();} catch (...) {limited_|=throttled(std::current_exception());}
    gate_.disconnect();
    channel_->scheduled=nullptr;
    router_.reset();
    std::vector<CloseOrder> plans;
    for (unsigned i=0;i<used_;++i)
        if (auto e=find(ids_[i]);e && !terminal(e->report.state)) plans.push_back({e->order,e->report,true});
    if (!plans.empty()) {
        auto future=offload(*setup_.helper,[plans,m=market_,k=*setup_.keys,
                            limited=limited_ || throttled(group_.failure)] {
            std::vector<Report> results;
            SessionClose::drain(plans,limited,[&](const CloseOrder& plan) {
                Https rest(m);
                return SessionClose::run(plan,{m,rest},k);
            },[](auto delay){std::this_thread::sleep_for(delay);},Clock::now,
            [&](const Order&,auto result){results.push_back(result.report);});
            return results;
        });
        auto results=future.get();
        for (unsigned i=0;i<plans.size();++i) {
            if (terminal(results[i].state)) gateway_.orders().apply(plans[i].order,results[i]);
            else std::osyncstream(std::cerr)<<"UNRESOLVED "<<market_.symbol<<" id="<<plans[i].order.id<<'\n';
        }
    }
    record();
}
void OkxWsPort::compare(const PositionBook& calculated,std::ostream& out) {
    for (unsigned i=0;i<trace_.size;++i) {
        const auto& row=trace_.rows[i];
        auto elapsed=[](Time begin,Time end) {
            return end==Time{} || begin==Time{} ? -1LL :
                std::chrono::duration_cast<std::chrono::nanoseconds>(end-begin).count();
        };
        out<<"WRITE "<<market_.symbol<<" id="<<row.id<<" action="
           <<(row.action==Action::place ? "place" : "cancel")<<" position="<<row.position
           <<" t2q_t2c_ns="<<elapsed(row.queued,row.initiated)
           <<" t2c_t3_ns="<<elapsed(row.initiated,row.completed)<<'\n';
    }
    if (trace_.dropped) out<<"WRITE_LOSS "<<market_.symbol<<" dropped="<<trace_.dropped<<'\n';
    auto snapshot=PositionBook::snapshot(market_,gateway_.account_snapshot());
    out<<"RECONCILE "<<market_.symbol<<" initial="<<signed_format(initial.net)
       <<" calculated="<<signed_format(calculated.net)<<" actual="<<signed_format(snapshot.net)
       <<" match="<<(snapshot.net==calculated.net)<<'\n';
}
} // namespace dt::strategy
