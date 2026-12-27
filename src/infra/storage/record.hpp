#pragma once
#include "strategy/dispatch_strategy.hpp"
#include "dualtrade/spsc.hpp"
#include <cstring>
#include <fstream>
#include <thread>

namespace dt::strategy {
enum class Tag : unsigned {
    quote,book,trade,execution,parent,feed,status,timer,command,
    setup,view,working,depth,bid,ask,intent,child,end
};
struct Setup {Rules rules; Parameters params; Venue venue; bool live; char base[21];};
struct View {Quote quote; PositionBook position; TradingStatus status; unsigned working;};
struct Depth {bool snapshot; std::int64_t previous,next,ts; Time read; unsigned bids,asks;};
constexpr Id rejected_id(Id index) noexcept {return (Id{1}<<63)|index;}
struct Submission {Id id,parent; ChildRequest order; char client[27];Block result;};
using Words=std::array<std::uint64_t,17>;
inline Words canonical(const Intent& i) noexcept {
    using U=std::uint64_t;
    auto& p=i.parent;
    return {U(i.op),i.id,U(i.child.side),U(i.child.price),U(i.child.size),U(i.child.type),
            p.id,U(p.algo),U(p.side),U(p.quantity),U(p.limit),U(p.display),
            U(p.start.time_since_epoch().count()),U(p.end.time_since_epoch().count()),
            p.slices,p.ticks,p.sweep};
}
// A local ABI, versioned and checksummed. No credentials, pointers or JSON.
struct Record {
    std::uint64_t serial{};
    Time at{};
    unsigned symbol{};
    Tag tag{};
    std::array<std::byte,192> data{};
    std::uint64_t checksum{};
    std::uint64_t hash() const noexcept {
        auto bytes=reinterpret_cast<const unsigned char*>(this);
        std::uint64_t h=0x4454530000000001ULL;
        for (unsigned i=0;i<offsetof(Record,checksum);++i) h=(h^bytes[i])*1099511628211ULL;
        return h;
    }
    template<class T> T get() const {
        static_assert(std::is_trivially_copyable_v<T> && sizeof(T)<=192);
        T value{};
        std::memcpy(&value,data.data(),sizeof(T));
        return value;
    }
};
using RecordRing=SpscRing<Record,32768>;
class Recorder {
    friend struct RecordProbe;
    RecordRing ring_;
    std::ofstream out_;
    std::jthread writer_;
    std::uint64_t serial_{},dropped_{};
    void write(std::stop_token);
public:
    Recorder(const std::string& directory,unsigned worker);
    ~Recorder();
    void push(unsigned symbol,Tag tag,Time at,const auto& data) noexcept {
        static_assert(std::is_trivially_copyable_v<std::decay_t<decltype(data)>> && sizeof(data)<=192);
        Record row{++serial_,at,symbol,tag};
        std::memcpy(row.data.data(),&data,sizeof data);
        if (!ring_.try_push(row)) ++dropped_;
    }
    std::uint64_t finish();
};
struct Capture {
    Recorder* recorder{};
    unsigned index{};
    void setup(const Market&,Rules,Parameters);
    void levels(const BookUpdate&) noexcept;
    void child(Id id,const Order&,Block,Time) noexcept;
    template<class S,class T> void input(const Dispatcher<S>& d,T value,Time t) noexcept {
        auto& sink=*recorder;
        View view{d.quote,d.position,d.status,d.active};
        view.quote.source={};
        sink.push(index,Tag::view,t,view);
        for (unsigned i=0;i<d.active;++i) sink.push(index,Tag::working,t,d.working[i]);
        if constexpr (std::same_as<T,Quote> || std::same_as<T,Trade>) value.source={};
        sink.push(index,Tag(Input(value).index()),t,value);
    }
};
void replay(const std::string&,std::string_view,std::ostream&);
} // namespace dt::strategy
