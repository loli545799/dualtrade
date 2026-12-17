#pragma once

#include "gateway.hpp"
#include "latency.hpp"
#include "outbox.hpp"
#include <array>
#include <boost/static_string/static_string.hpp>
#include <memory>
#include <atomic>
#include <vector>

namespace dt {
// Login and subscription are shared with the order feed. Acknowledgements
// confirm request handling, while only the orders channel confirms execution.
struct WsHooks;
// A correlated cancellation failure may mean filled, canceled or missing.
struct CancelUnconfirmed : ApiError {using ApiError::ApiError;};
struct WsAck {
    Action action;
    std::string id;
    std::int64_t in_us{}, out_us{};
};

std::string encode_ws_order(const Market&, const Rules&, Action, const Order&, std::int64_t server_ms);

using WsFrame = boost::static_string<6144>;
inline constexpr std::size_t ws_cancel_limit = safety::batch_size;

class WsOrderCodec {
    std::int64_t instrument_;
    bool perpetual_;
    boost::static_string<64> prefix_;
    friend class WsOrders;
    void encode_batch(WsFrame&, std::string_view request, std::span<const std::string_view>) const;
public:
    WsOrderCodec(const Market&, const Rules&);
    void encode(WsFrame&, Action, const Order&, std::int64_t server_ms) const;
    bool placements(WsFrame&,std::string_view,std::span<const Queued>) const noexcept;
};

// Single executor. The front slot belongs to the writer until completion.
// push publishes only after build succeeds, and returns whether to start I/O.
class WsWriteQueue {
    struct Slot { WsFrame frame; WriteStamp stamp; };
    std::vector<Slot> slots_;
    std::size_t head_{}, size_{};
public:
    explicit WsWriteQueue(std::size_t capacity = 33) : slots_(capacity) {}
    WsWriteQueue(const WsWriteQueue&) = delete;
    WsWriteQueue& operator=(const WsWriteQueue&) = delete;
    bool empty() const noexcept { return !size_; }
    std::size_t size() const noexcept { return size_; }
    template<class Build> bool push(Build&& build) {
        if (size_ == slots_.size()) throw ApiError("WS write queue full");
        auto& slot = slots_[(head_ + size_) % slots_.size()];
        slot.frame.clear();
        slot.stamp={};
        build(slot.frame);
        return size_++ == 0;
    }
    std::string_view front() const {
        if (empty()) throw ApiError("empty WS write queue");
        const auto& slot = slots_[head_].frame;
        return {slot.data(), slot.size()};
    }
    void tag_last(WriteStamp stamp) {
        if (empty()) throw ApiError("empty WS write queue");
        stamp.tick.queued=Clock::now(); // t2b, before notifying the writer
        slots_[(head_+size_-1)%slots_.size()].stamp=stamp;
    }
    void initiated() {
        if (empty()) throw ApiError("empty WS write queue");
        auto& stamp=slots_[head_].stamp;
        if (stamp.log) stamp.tick.initiated=Clock::now(); // t2c
    }
    void complete(Clock::time_point now) {
        if (empty()) throw ApiError("empty WS write queue");
        slots_[head_].stamp.complete(now);
        pop();
    }
    void pop() {
        if (empty()) throw ApiError("empty WS write queue");
        head_ = (head_ + 1) % slots_.size();
        --size_;
    }
};

// One private connection. Fixed 27-byte wire IDs, no key allocation on ACK.
// The 32-slot limit makes a linear scan bounded even during an outage.
class WsRequests {
    struct Slot {
        std::array<char, 27> key;
        bool batch;
        Clock::time_point deadline;
    };
    std::array<Slot, 32> slots_{};
    Clock::time_point earliest_{Clock::time_point::max()};
    friend class WsOrders;
    void recompute();
    void finish_batch();
    void insert(Action, std::string_view, Clock::time_point, bool batch);
    bool has(std::string_view request, bool include_batch) const;
    std::size_t size_{};
public:
    static constexpr auto timeout = std::chrono::seconds(3);
    std::size_t size() const { return size_; }
    void start(Action, std::string_view id, Clock::time_point now);
    bool contains(std::string_view request) const;
    void finish(std::string_view request);
    Clock::time_point earliest() const { return earliest_; }
};

namespace strategy {class OkxWsPort;}
class WsOrders {
    friend class strategy::OkxWsPort;
    friend struct RiskProbe;
    // Only the strategy gateway may supply the process admission timestamp.
    Block stage_at(Action,const Order&,const Quote&,Clock::time_point admitted);
    Gateway& gateway_;
    WsOrderCodec codec_;
    std::unique_ptr<WsWriteQueue> owned_;
    WsWriteQueue& writes_;
    std::function<void(bool)> notify_;
    std::string spare_id_;
    struct Batch {
        boost::static_string<32> request;
        std::array<std::string_view, ws_cancel_limit> ids{}; // immutable OMS keys
        std::size_t count{};
        Action action=Action::cancel;
    } batch_;
    Outbox staged_;
    void reject_unsent(const Order&,Block) noexcept;
    Tokens* place_tokens_{},*cancel_tokens_{};
    WriteTrace* trace_{};
    const std::atomic<bool>* kill_{};
    bool stopping_{};
    std::uint64_t sequence_{};
    void check_session() const;
    void publish(bool idle);
    void ack(const WsHooks&, Action, std::string_view, std::int64_t in, std::int64_t out);
    WriteStamp trigger_{};
    WsRequests pending_;
    bool subscribed_ = false;
    void enqueue(Action, const Order&, const Quote* quote);
public:
    WsOrders(Gateway&, std::function<void(std::string)>);
    // The queue must outlive the router. Notify gets true on idle -> busy.
    WsOrders(Gateway&, WsWriteQueue&, std::function<void(bool)> notify);
    ~WsOrders();
    WsOrders(const WsOrders&) = delete;
    WsOrders& operator=(const WsOrders&) = delete;
    bool ready() const { return subscribed_; }
    size_t outstanding() const { return pending_.size(); }
    Clock::time_point next_deadline() const { return pending_.earliest(); }
    void on_quote(const WsHooks&,const Quote&,Clock::time_point read,LatencyLog&);
    void place(const Order& order, const Quote& quote) { enqueue(Action::place, order, &quote); }
    void cancel(std::string_view id);
    // Only the multi-order runner opts in. Token owners outlive reconnects.
    void stop_placements() noexcept {stopping_=true;}
    void trace(WriteTrace& log) noexcept {trace_=&log; log.boundary();}
    void initiated() noexcept {if (trace_) trace_->initiated(Clock::now());}
    void completed(Clock::time_point t) noexcept {if (trace_) trace_->complete(t);}
    void schedule(Tokens& places,Tokens& cancels,const std::atomic<bool>* kill=nullptr) noexcept {
        kill_=kill;
        place_tokens_=&places; cancel_tokens_=&cancels;
    }
    bool stage(Action action,const Order& order,const Quote& quote) {
        return stage_at(action,order,quote,Clock::now())==Block::none;
    }
    void pump();
    struct Failure {ClientId id; Action action; std::int64_t code;};
    std::array<Failure,safety::batch_size> failures{};
    unsigned failed{};
    unsigned waiting() const noexcept {return staged_.size();}
    // Explicit only. Each order occupies a request slot. One batch per session in flight.
    void cancel_batch(std::span<const std::string_view> ids);
    WireStatus try_receive(std::string_view message,const WsHooks&);
    void receive(std::string_view message, const WsHooks&);
    // One executor, one account, one instrument. A failed write is never replayed.
    static void run(Gateway&, const WsHooks&, std::chrono::seconds timeout);
};

struct WsLoopOptions {
    bool busy_poll{};
    unsigned warm_us{};
};

struct WsHooks {
    std::function<void(WsOrders&, const Quote&)> quote;
    std::function<void(WsOrders&, const WsAck&)> ack;
    std::function<void(WsOrders&, const ManagedOrder&)> order;
    std::function<bool()> done;
    std::function<bool()> waiting;
    // Only after a fully correlated batch response. Failures also trigger recovery.
    std::function<void(WsOrders&, std::string_view, std::int64_t)> cancel_error;

    unsigned sources=1;
    WsLoopOptions loop{};
};
} // namespace dt
