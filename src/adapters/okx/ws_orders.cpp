#include "dualtrade/ws_orders.hpp"
#include "dualtrade/builtin.hpp"
#include "adapters/digits.hpp"
#include "okx_json.hpp"
#include "adapters/wire.hpp"
#include <algorithm>

namespace dt {
namespace {
std::string_view operation(Action action) {
    return action == Action::place ? "order" : "cancel-order";
}

struct BatchResult {
    std::array<std::int64_t, ws_cancel_limit> codes{};
    std::int64_t error{};
};

// No notifications or request removal until the complete set is correlated.
std::optional<BatchResult> batch_result(const json::value& root, std::span<const std::string_view> ids,Action action) {
    std::int64_t code;
    if (wire::text(root,"op")!=(action==Action::place ? "batch-orders" : "batch-cancel-orders") || !wire::integer(wire::field(root,"code"),code))
        return {};
    if (code != 0 && code != 1 && code != 2) throw_okx_error(code);
    const auto rows=wire::array(root,"data");
    if (!rows || rows->size()!=ids.size()) return {};
    BatchResult result;
    std::array<bool, ws_cancel_limit> seen{};
    std::size_t failed = 0;
    for (const auto& row : *rows) {
        auto found = std::find(ids.begin(), ids.end(), wire::text(row, "clOrdId"));
        if (found==ids.end()) return {};
        const auto i = found - ids.begin();
        if (seen[i]) return {};
        seen[i] = true;
        std::int64_t status;
        if (!wire::integer(wire::field(row,"sCode"),status)) return {};
        result.codes[i] = status;
        if (status) {
            ++failed;
            if (!result.error || status == 50011 || status == 50061) result.error = status;
        } else {
            if (wire::text(row,"sCode")!="0" || wire::text(row,"ordId").empty()) return {};
        }
    }
    if (code!=(!failed ? 0 : failed==ids.size() ? 1 : 2)) return {};
    return result;
}
} // namespace

void WsRequests::start(Action action, std::string_view id, Clock::time_point now) {
    insert(action, id, now, false);
}

void WsRequests::insert(Action action, std::string_view id, Clock::time_point now, bool batch) {
    check_id(id);
    require(action == Action::place || action == Action::cancel, "invalid WS operation");
    require(now < earliest(), "WS response timeout");
    require(size_ < (action == Action::place ? slots_.size()/2 : slots_.size()), "WS request queue full");
    auto& slot = slots_[size_];
    slot.key.front() = action == Action::place ? 'p' : 'c';
    std::copy(id.begin(), id.end(), slot.key.begin()+1);
    require(!has({slot.key.data(), slot.key.size()}, true), "duplicate outstanding WS request");
    slot.batch = batch;
    slot.deadline = now + timeout;
    earliest_ = std::min(earliest_, slot.deadline);
    ++size_;
}

bool WsRequests::contains(std::string_view request) const { return has(request, false); }

bool WsRequests::has(std::string_view request, bool include_batch) const {
    for (std::size_t i = 0; i < size_; ++i) {
        const auto& slot = slots_[i];
        if ((include_batch || !slot.batch) && std::string_view(slot.key.data(), slot.key.size()) == request)
            return true;
    }
    return false;
}

void WsRequests::finish(std::string_view request) {
    for (std::size_t i = 0; i < size_; ++i) {
        const auto& slot = slots_[i];
        if (!slot.batch && std::string_view(slot.key.data(), slot.key.size()) == request) {
            const bool was_first = slot.deadline == earliest_;
            slots_[i] = slots_[--size_];
            if (was_first) recompute();
            return;
        }
    }
    throw ApiError("unknown WS request");
}

void WsRequests::finish_batch() {
    std::size_t keep = 0;
    for (std::size_t i = 0; i < size_; ++i)
        if (!slots_[i].batch) slots_[keep++] = slots_[i];
    size_ = keep;
    recompute();
}

void WsRequests::recompute() {
    earliest_ = Clock::time_point::max();
    for (std::size_t i = 0; i < size_; ++i) earliest_ = std::min(earliest_, slots_[i].deadline);
}

WsOrderCodec::WsOrderCodec(const Market& m, const Rules& rules)
    : instrument_(rules.inst_id_code), perpetual_(m.traits().perpetual) {
    require(okx(m) && instrument_ > 0, "missing OKX demo instrument code");
    prefix_ = R"({"instIdCode":)";
    prefix_ += detail::Digits{}.integer(instrument_);
    prefix_ += R"(,"clOrdId":")";
}

void WsOrderCodec::encode(WsFrame& msg, Action action, const Order& o, std::int64_t server_ms) const {
    check_id(o.id);
    require(action == Action::place || action == Action::cancel, "invalid WS operation");
    detail::Digits digits;
    msg = R"({"id":")";
    msg += action == Action::place ? 'p' : 'c';
    msg += o.id;
    msg += R"(","op":")";
    msg += operation(action);
    if (action == Action::place) {
        require(server_ms > 0 && server_ms < 4'102'444'800'000 && o.price > 0 && o.size > 0 &&
                (!o.reduce_only || perpetual_) && (o.side == Side::buy || o.side == Side::sell),
                "invalid WS order");
        msg += R"(","expTime":")";
        msg += digits.integer(server_ms + 1500);
    }
    msg += R"(","args":[)";
    msg += prefix_;
    msg += o.id;
    msg += '"';
    if (action == Action::place) {
        msg += perpetual_ ? R"(,"tdMode":"cross")" : R"(,"tdMode":"cash")";
        msg += o.side == Side::buy ? R"(,"side":"buy")" : R"(,"side":"sell")";
        require(!name(o.type).empty(),"invalid order type");
        msg += R"(,"ordType":")";
        msg += name(o.type);
        msg += R"(","px":")";
        msg += digits.amount(o.price);
        msg += R"(","sz":")";
        msg += digits.amount(o.size);
        msg += '"';
        if (o.reduce_only) msg += R"(,"reduceOnly":true)";
    }
    msg += "}]}";
}

bool WsOrderCodec::placements(WsFrame& msg,std::string_view request,std::span<const Queued> rows) const noexcept {
    if (rows.size()<2 || rows.size()>safety::batch_size || request.empty() || request.size()>32 ||
        request.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")!=request.npos)
        return false;
    auto expiry=rows.front().expires;
    for (const auto& row:rows) {
        auto& o=row.order;
        if (row.action!=Action::place || !valid_id(o.id) || name(o.type).empty() || o.price<=0 || o.size<=0 ||
            (o.side!=Side::buy && o.side!=Side::sell) || (o.reduce_only && !perpetual_) || row.expires<=0) return false;
        expiry=std::min(expiry,row.expires);
    }
    detail::Digits digits;
    msg=R"({"id":")";
    msg+=request;
    msg+=R"(","op":"batch-orders","expTime":")";
    msg+=digits.integer(expiry);
    msg+=R"(","args":[)";
    for (const auto& row:rows) {
        if (msg.back()!='[') msg+=',';
        const auto& o=row.order;
        msg+=prefix_;
        msg+=o.id;
        msg+=perpetual_ ? R"(","tdMode":"cross")" : R"(","tdMode":"cash")";
        msg+=o.side==Side::buy ? R"(,"side":"buy")" : R"(,"side":"sell")";
        msg+=R"(,"ordType":")";
        msg+=name(o.type);
        msg+=R"(","px":")";
        msg+=digits.amount(o.price);
        msg+=R"(","sz":")";
        msg+=digits.amount(o.size);
        msg+='"';
        if (o.reduce_only) msg+=R"(,"reduceOnly":true)";
        msg+='}';
    }
    msg+="]}";
    return true;
}

// Only called after validating all IDs and generating a local request number.
void WsOrderCodec::encode_batch(WsFrame& msg, std::string_view request,
                                std::span<const std::string_view> ids) const {
    msg = R"({"id":")";
    msg += request;
    msg += R"(","op":"batch-cancel-orders","args":[)";
    for (const auto id : ids) {
        if (msg.back() != '[') msg += ',';
        msg += prefix_;
        msg += id;
        msg += R"("})";
    }
    msg += "]}";
}

std::string encode_ws_order(const Market& m, const Rules& rules, Action action,
                            const Order& o, std::int64_t server_ms) {
    WsFrame msg;
    WsOrderCodec(m,rules).encode(msg,action,o,server_ms);
    return {msg.data(), msg.size()};
}

WsOrders::WsOrders(Gateway& gateway, std::function<void(std::string)> send)
    : gateway_(gateway), codec_(gateway.api_.market, gateway.rules_),
      owned_(std::make_unique<WsWriteQueue>(1)), writes_(*owned_),
      notify_([this, send = std::move(send)](bool) {
          std::string msg(writes_.front());
          writes_.pop();
          send(std::move(msg));
      }) {
    require(gateway_.ready_, "prepare an OKX instrument first");
    spare_id_.reserve(26);
}

WsOrders::WsOrders(Gateway& gateway, WsWriteQueue& writes, std::function<void(bool)> notify)
    : gateway_(gateway), codec_(gateway.api_.market, gateway.rules_), writes_(writes),
      notify_(std::move(notify)) {
    require(gateway_.ready_ && notify_, "prepare an OKX instrument and writer first");
    spare_id_.reserve(26);
}

void WsOrders::check_session() const {
    require(ready(), "orders channel is not ready");
    require(gateway_.rules_.inst_id_code == codec_.instrument_, "instrument code changed; reconnect");
}

void WsOrders::publish(bool idle) {
    try { notify_(idle); }
    catch (...) {
        gateway_.recovery_required_=true;
        subscribed_=false;
        throw;
    }
}

void WsOrders::on_quote(const WsHooks& hooks,const Quote& quote,Clock::time_point read,LatencyLog& log) {
    struct Restore {
        WriteStamp& target;
        WriteStamp previous;
        ~Restore(){target=previous;}
    } restore{trigger_,trigger_};
    trigger_={&log,{read,quote.received,{},{}}};
    hooks.quote(*this,quote);
}

void WsOrders::enqueue(Action action, const Order& o, const Quote* quote) {
    auto stamp=trigger_;
    if (stamp.log && action==Action::place) stamp.tick.decision=Clock::now();
    check_session();
    const auto now = now_ms() + gateway_.offset_;
    if (action == Action::place) {
        gateway_.validate_place(o, *quote);
        require(quote->exchange_ms > 0 && quote->exchange_ms >= now - 2000 &&
                quote->exchange_ms <= now + 250, "stale exchange quote");
    }
    const bool idle = writes_.push([&](WsFrame& msg) {
        codec_.encode(msg, action, o, now);
        pending_.start(action, o.id, Clock::now());
        if (action == Action::place) {
            try { gateway_.register_place(o,Clock::now()); }
            catch (...) {
                --pending_.size_; // start appended the last slot, still unpublished
                pending_.recompute();
                throw;
            }
        }
    });
    if (stamp.log && action==Action::place) writes_.tag_last(stamp);
    publish(idle);
}

Block WsOrders::stage_at(Action action,const Order& o,const Quote& q,Clock::time_point admitted) {
    if (!place_tokens_ || !cancel_tokens_ || !ready() ||
        gateway_.rules_.inst_id_code!=codec_.instrument_) return Block::recovering;
    if (staged_.full()) return Block::risk;
    const auto ms=now_ms()+gateway_.offset_;
    if (action==Action::place) {
        if (stopping_ || (kill_ && kill_->load())) return Block::risk;
        if (q.exchange_ms<ms-2000 || q.exchange_ms>ms+250) return Block::stale;
        auto reason=gateway_.check_admission(o,q,admitted);
        if (reason!=Block::none) return reason;
        gateway_.register_place(o,admitted);
    } else {
        auto* entry=gateway_.orders_.find(o.id);
        if (action!=Action::cancel || !entry || terminal(entry->report.state)) return Block::invalid;
    }
    // One owner checked capacity above. No concurrent push can fill this slot.
    staged_.push(action,o,Clock::now(),ms+1500);
    return Block::none;
}

void WsOrders::reject_unsent(const Order& order,Block why) noexcept {
    auto* entry=gateway_.orders_.find(order.id);
    if (entry && entry->report.state==State::unknown) {
        Report rejected{State::rejected,0};
        rejected.local_rejection=why;
        gateway_.orders_.try_apply(entry->order,rejected);
    }
}

WsOrders::~WsOrders() {
    // The next Engine::collect consumes these terminals and settles the holds.
    while (staged_.size()) {
        const auto& row=staged_.front();
        if (row.action==Action::place) reject_unsent(row.order,Block::recovering);
        staged_.pop(1);
    }
}

void WsOrders::pump() {
    if (!ready() || !writes_.empty()) return;
    const auto exchange_now=now_ms()+gateway_.offset_;
    while (staged_.size()) {
        auto& row=staged_.front();
        auto& entry=gateway_.orders_.at(row.order.id);
        if (row.action==Action::place && (stopping_ || (kill_ && kill_->load()) ||
            exchange_now>=row.expires)) {
            reject_unsent(row.order,exchange_now>=row.expires ? Block::stale : Block::risk);
            staged_.pop(1);
        } else if (row.action==Action::cancel && terminal(entry.report.state)) staged_.pop(1);
        else break;
    }
    if (!staged_.size()) return;
    auto action=staged_.front().action;
    auto limit=action==Action::place ? 16u : 32u;
    if (pending_.size()>=limit) return;
    auto rows=staged_.next(batch_.count ? 1 : limit-pending_.size());
    auto now=Clock::now();
    if (action==Action::place && gateway_.recovery_required()) return;
    auto& tokens=action==Action::place ? *place_tokens_ : *cancel_tokens_;
    if (!tokens.take(rows.size(),now)) {
        if (trace_) ++trace_->denials;
        staged_.blocked(rows.size(),now);
        return;
    }
    if (action==Action::cancel && rows.size()>1) {
        std::array<std::string_view,ws_cancel_limit> ids;
        unsigned n=0;
        for (const auto& row:rows) {
            auto& entry=gateway_.orders_.at(row.order.id);
            if (!terminal(entry.report.state)) {
                ids[n++]=entry.order.id;
                if (trace_) trace_->append(row);
            }
        }
        staged_.pop(rows.size());
        if (n>1) cancel_batch(std::span(ids).first(n));
        else if (n) cancel(ids[0]);
        return;
    }
    bool idle=writes_.push([&](WsFrame& msg) {
        auto requests=pending_;
        Batch batch;
        batch.action=action;
        for (auto& row:rows) {
            auto& entry=gateway_.orders_.at(row.order.id);
            requests.insert(action,entry.order.id,now,rows.size()>1);
            batch.ids[batch.count++]=entry.order.id;
        }
        if (rows.size()==1) codec_.encode(msg,action,rows.front().order,rows.front().expires-1500);
        else {
            batch.request='b';
            batch.request+=detail::Digits{}.integer(++sequence_);
            if (action==Action::place) {
                require(codec_.placements(msg,batch.request,rows),"invalid placement batch");
            } else codec_.encode_batch(msg,batch.request,std::span(batch.ids).first(rows.size()));
            batch_=batch;
        }
        pending_=requests;
    });
    if (trace_) for (const auto& row:rows) trace_->append(row);
    // Single writer. Pop immediately before publish, which can enter Beast
    // async_write synchronously. From here even a failed write is ambiguous:
    // reconcile every published ID, never infer non-delivery from a lookup.
    staged_.pop(rows.size());
    publish(idle);
}

void WsOrders::cancel(std::string_view id) {
    const auto& entry = gateway_.orders_.at(id);
    require(!terminal(entry.report.state), "cannot cancel a terminal order");
    enqueue(Action::cancel, entry.order, nullptr);
}

void WsOrders::cancel_batch(std::span<const std::string_view> ids) {
    check_session();
    require(!batch_.count, "WS cancel batch already pending");
    require(ids.size() >= 2 && ids.size() <= ws_cancel_limit, "expected 2..20 cancellations");
    const bool idle = writes_.push([&](WsFrame& msg) {
        // Stage the whole batch: no partial reservations if even the last ID fails.
        auto staged = pending_;
        Batch batch;
        auto now = Clock::now();
        for (auto id : ids) {
            const auto& entry = gateway_.orders_.at(id);
            require(!terminal(entry.report.state), "cannot cancel a terminal order");
            staged.insert(Action::cancel, id, now, true);
            batch.ids[batch.count++] = entry.order.id;
        }
        batch.request = 'b';
        require(sequence_ < INT64_MAX, "WS request ID exhausted");
        batch.request += detail::Digits{}.integer(++sequence_);
        codec_.encode_batch(msg, {batch.request.data(), batch.request.size()}, ids);
        batch_ = batch;
        pending_ = staged;
    });
    publish(idle);
}

void WsOrders::ack(const WsHooks& hooks, Action action, std::string_view id,
                   std::int64_t in, std::int64_t out) {
    // Keep owning WsAck semantics, including for reentrant callbacks.
    WsAck result{action, std::move(spare_id_), in, out};
    result.id.assign(id);
    if (hooks.ack) hooks.ack(*this, result);
    spare_id_ = std::move(result.id);
}

void WsOrders::receive(std::string_view message, const WsHooks& hooks) {
    if (try_receive(message,hooks)==WireStatus::malformed) throw ApiError("invalid WS message");
}

WireStatus WsOrders::try_receive(std::string_view message,const WsHooks& hooks) try {
    failed=0;
    if (Clock::now() >= next_deadline()) throw ApiError("WS response timeout");
    auto bad=[&] {gateway_.recovery_required_=true; return WireStatus::malformed;};
    unsigned char scratch[32768];
    json::monotonic_resource arena(scratch);
    boost::system::error_code ec;
    auto root=json::parse(message,ec,&arena);
    if (ec || !root.is_object()) return bad();
    std::int64_t code;
    if (wire::text(root,"event")=="error") {
        if (!wire::integer(wire::field(root,"code"),code)) return bad();
        throw_okx_error(code);
    }
    if (!wire::field(root,"op")) {
        Order temp;
        auto event=apply_order_message(gateway_.api_.market,gateway_.orders_,root,
            [&](const ManagedOrder& entry){if (hooks.order) hooks.order(*this,entry);},temp);
        if (event==OrderEvent::malformed) return bad();
        if (event==OrderEvent::subscribe) subscribed_=true;
        return WireStatus::ok;
    }
    auto req=wire::text(root,"id");
    auto in=wire::field(root,"inTime"),out=wire::field(root,"outTime");
    std::int64_t received=0,sent=0;
    if (req.empty() || (in && !wire::integer(in,received)) || (out && !wire::integer(out,sent)) ||
        !wire::integer(wire::field(root,"code"),code)) return bad();
    if (batch_.count && req==std::string_view(batch_.request.data(),batch_.request.size())) {
        const auto completed=batch_;
        const auto ids=std::span(completed.ids).first(completed.count);
        auto result=batch_result(root,ids,completed.action);
        if (!result) return bad();
        pending_.finish_batch();
        batch_.count=0;
        if (result->error) gateway_.recovery_required_=true;
        for (std::size_t i=0;i<ids.size();++i) {
            auto& entry=gateway_.orders_.at(ids[i]);
            auto status=result->codes[i];
            if (!status) {
                if (completed.action==Action::place) gateway_.orders_.apply(entry.order,{State::accepted,0});
                ack(hooks,completed.action,ids[i],received,sent);
            } else {
                failures[failed++]={ClientId(ids[i]),completed.action,status};
                if (completed.action==Action::cancel && hooks.cancel_error) hooks.cancel_error(*this,ids[i],status);
                if (completed.action==Action::place && (status==51000 || status==51008) &&
                    entry.report.state==State::unknown) gateway_.orders_.apply(entry.order,{State::rejected,0});
            }
        }
        if (result->error) throw_okx_error(result->error);
        return WireStatus::ok;
    }
    if (!pending_.contains(req)) return WireStatus::control;
    const auto action=req.front()=='p' ? Action::place : Action::cancel;
    const auto id=req.substr(1);
    if (wire::text(root,"op")!=operation(action)) return bad();
    if (code==50011 || code==50061) throw_okx_error(code);
    auto row=wire::single(root);
    std::int64_t status;
    if (!row || !wire::integer(wire::field(*row,"sCode"),status)) return bad();
    if (status==50011 || status==50061) throw_okx_error(status);
    auto returned=wire::text(*row,"clOrdId");
    if (action==Action::cancel && (status==51400 || code==51400) && (returned.empty() || returned==id))
        throw CancelUnconfirmed("ambiguous OKX cancellation, query original order");
    if (returned!=id) return bad();
    auto& entry=gateway_.orders_.at(id);
    if (code || status) {
        failures[failed++]={ClientId(id),action,status ? status : code};
        // Only a correlated refusal can close an unknown placement.
        auto error=(code==51008 || code==51000 || !status) ? code : status;
        if ((error==51008 || error==51000) && action==Action::place && entry.report.state==State::unknown) {
            gateway_.orders_.apply(entry.order,{State::rejected,0});
            pending_.finish(req);
        }
        throw_okx_error(error);
    }
    if (wire::text(*row,"sCode")!="0" || wire::text(*row,"ordId").empty()) return bad();
    pending_.finish(req);
    if (action==Action::place) gateway_.orders_.apply(entry.order,{State::accepted,0});
    ack(hooks,action,id,received,sent);
    return WireStatus::ok;
} catch (...) {
    // Applies to custom executors as well as the built-in network session.
    // Targeted cancellation remains possible while new placement is paused.
    gateway_.recovery_required_=true;
    throw;
}
} // namespace dt
