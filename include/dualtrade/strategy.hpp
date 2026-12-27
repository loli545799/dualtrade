#pragma once
#include "market/book.hpp"
#include <dualtrade/execution.hpp>
#include "position.hpp"
#include <concepts>
#include <type_traits>

namespace dt::strategy {
using Time=Clock::time_point;
using Id=std::uint64_t;
enum class Channel { bbo,books,trades,orders };
enum class Health { live,stale,gap,resync };
using dt::Block;
struct FeedStatus {Channel channel; Health state; Time at;};
struct TradingStatus {
    Block reason{Block::stale};
    bool ready() const noexcept {return reason==Block::none;}
};
enum class Algorithm { twap,iceberg };
struct ParentRequest {
    Id id;
    Algorithm algo;
    Side side;
    Fixed quantity,limit,display;
    Time start,end;
    unsigned slices,ticks;
    bool sweep;
};
struct ChildRequest {Side side; Fixed price,size; OrderType type;};
enum class Operation { place,cancel,submit_parent,cancel_parent };
struct Intent {
    Operation op;
    Id id;
    ChildRequest child;
    ParentRequest parent;
};
enum class ExecKind { ack,reject,update,fill,cancel_reject };
struct ExecEvent {
    ExecKind kind;
    Id id,parent;
    State state;
    Fixed filled,price,size,average,fee;
    std::int64_t code,exchange_ms;
    bool derived,local;
};
enum class ParentKind { accepted,rejected,progress,paused,resumed,done };
enum class Phase { pending,working,paused,canceling,done };
enum class Reason { none,filled,canceled,expired,failed,budget };
struct ParentEvent {
    ParentKind kind;
    Id id;
    Fixed filled,average,fee,working;
    Phase phase;
    Reason reason;
};
enum class CommandKind { submit,cancel,stop,resume,parameter };
struct Command {
    CommandKind kind;
    Id id;
    Algorithm algo;
    Side side;
    Fixed quantity,limit,display;
    unsigned duration_ms,slices,ticks;
    bool sweep;
    char key[32];
    std::int64_t value;
};
static_assert(std::is_trivial_v<Command> && std::is_standard_layout_v<Command>);
struct WorkingOrder {Id id,parent; ChildRequest order; Fixed filled; State state;};
class Intents {
    std::array<Intent,16> entries_;
    unsigned size_{};
public:
    bool push(const Intent& value) noexcept {
        if (size_==entries_.size()) return false;
        entries_[size_++]=value;
        return true;
    }
    void clear() noexcept {size_=0;}
    std::span<const Intent> values() const noexcept {return {entries_.data(),size_};}
};

class Context {
    Time time_;
    const Rules& rules_;
    const Quote& quote_;
    const DepthBook& book_;
    const PositionBook& position_;
    std::span<const WorkingOrder> orders_;
    TradingStatus status_;
    Intents& intents_;
    Time& timer_;
public:
    Context(Time now,const Rules& r,const Quote& q,const DepthBook& b,const PositionBook& pos,
            std::span<const WorkingOrder> orders,TradingStatus status,Intents& out,Time& timer) noexcept
        :time_(now),rules_(r),quote_(q),book_(b),position_(pos),orders_(orders),status_(status),
         intents_(out),timer_(timer) {}
    Time now() const noexcept {return time_;}
    const Rules& rules() const noexcept {return rules_;}
    const Quote& quote() const noexcept {return quote_;}
    const DepthBook& book() const noexcept {return book_;}
    const PositionBook& position() const noexcept {return position_;}
    auto orders() const noexcept {return orders_;}
    auto trading_status() const noexcept {return status_;}
    bool place(ChildRequest child) noexcept {return intents_.push({Operation::place,0,child,{}});}
    bool cancel(Id id) noexcept {return intents_.push({Operation::cancel,id,{},{}});}
    bool submit_parent(ParentRequest parent) noexcept {return intents_.push({Operation::submit_parent,parent.id,{},parent});}
    bool cancel_parent(Id id) noexcept {return intents_.push({Operation::cancel_parent,id,{},{}});}
    void set_timer(Time deadline) noexcept {timer_=deadline;}
};
template<class S> concept Strategy=requires {{S::name}->std::convertible_to<std::string_view>;};
template<class S> concept Books=requires(S& s,Context& c){s.on_book(c,c.book(),BookEvent::change);};
template<class S> concept Trades=requires(S& s,Context& c,const Trade& t){s.on_trade(c,t);};
template<class S> concept Warmable=requires(const S& s,const Quote& q,const Rules& r){s.warm(q,r);};
template<Strategy... S> struct StrategyRegistry {
    template<class Fn> static bool visit(std::string_view name,Fn&& fn) {
        return ((name==S::name && (fn.template operator()<S>(),true)) || ...);
    }
};
// A non-shadow order stays addressable through reconnects until settlement.
// A placement returning Block::unknown uses its original key for recovery.
template<class Port> concept TrackedOrders=requires(Port& p,Id serial,Order& o,const Report& r) {
    {p.key(serial)} -> std::convertible_to<std::string_view>;
    o.id=p.key(serial);
    {p.connected()} -> std::same_as<bool>;
    {p.generation()} -> std::unsigned_integral;
    {p.find(o.id)} -> std::same_as<const ManagedOrder*>;
    {p.settle(o,r)} -> std::same_as<void>;
};
template<class Port> concept PaperFeed=requires(Port& p,const DepthBook& b,const Trade& t) {
    {p.on_book(b,BookEvent::change)} -> std::same_as<void>;
    {p.on_trade(t)} -> std::same_as<void>;
};
template<class Port> concept ExecutionPort=requires(Port& p,const Order& o,const Quote& q) {
    typename std::bool_constant<Port::shadow>;
    typename std::bool_constant<Port::paper>;
    {p.place(o,q)} -> std::same_as<Block>;
    {p.cancel(o)} -> std::same_as<Block>;
} && !(Port::shadow && Port::paper) &&
    (Port::shadow || TrackedOrders<Port>) && (!Port::paper || PaperFeed<Port>);

struct Parameters {
    Fixed quantity{},limit{},display{};
    unsigned slices=3,duration_ms=6000,ticks=2,levels=5,budget_ns=5000,pool=safety::pool;
    Side side=Side::buy;
    bool sweep{},incremental{},cancel_on_stale=true;
    Algorithm algo=Algorithm::twap;
};
inline constexpr std::string_view placeholder="dt000000000000000000000000";
inline Order materialize(const ChildRequest& req,std::string_view key=placeholder,Id parent=0) noexcept {
    Order order(key,req.side,req.price,req.size);
    order.type=req.type;
    order.parent=parent;
    return order;
}
} // namespace dt::strategy
