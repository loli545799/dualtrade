#include "dualtrade/ws_orders.hpp"
#include "dualtrade/builtin.hpp"
#include "digits.hpp"
#include "okx_json.hpp"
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
BatchResult batch_result(const json::value& root, std::span<const std::string_view> ids) {
    require(str(root, "op") == "batch-cancel-orders", "wrong WS batch operation");
    const auto code = integer(root.at("code"));
    if (code != 0 && code != 1 && code != 2) throw_okx_error(code);
    const auto& rows = root.at("data").as_array();
    require(rows.size() == ids.size(), "incomplete WS batch response");
    BatchResult result;
    std::array<bool, ws_cancel_limit> seen{};
    std::size_t failed = 0;
    for (const auto& row : rows) {
        auto found = std::find(ids.begin(), ids.end(), str(row, "clOrdId"));
        require(found != ids.end(), "unknown WS batch order");
        const auto i = found - ids.begin();
        require(!seen[i], "duplicate WS batch result");
        seen[i] = true;
        const auto status = integer(row.at("sCode"));
        result.codes[i] = status;
        if (status) {
            ++failed;
            if (!result.error || status == 50011 || status == 50061) result.error = status;
        } else {
            require(str(row, "sCode") == "0" && !str(row, "ordId").empty(), "invalid WS batch success");
        }
    }
    require(code == (!failed ? 0 : failed == ids.size() ? 1 : 2), "inconsistent WS batch results");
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
        msg += R"(,"ordType":"post_only","px":")";
        msg += digits.amount(o.price);
        msg += R"(","sz":")";
        msg += digits.amount(o.size);
        msg += '"';
        if (o.reduce_only) msg += R"(,"reduceOnly":true)";
    }
    msg += "}]}";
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

void WsOrders::enqueue(Action action, const Order& o, const Quote* quote) {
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
            try { gateway_.register_place(o); }
            catch (...) {
                --pending_.size_; // start appended the last slot, still unpublished
                pending_.recompute();
                throw;
            }
        }
    });
    publish(idle);
}

void WsOrders::cancel(const std::string& id) {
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
    hooks.ack(*this, result);
    spare_id_ = std::move(result.id);
}

void WsOrders::receive(std::string_view message, const WsHooks& hooks) try {
    if (Clock::now() >= next_deadline()) throw ApiError("WS response timeout");
    // Lifetime is one call, including nested callbacks. Larger pushes can spill
    // to the upstream allocator without retrying any application callbacks.
    unsigned char scratch[32768];
    json::monotonic_resource arena(scratch);
    auto root = json::parse(message, &arena);
    if (auto* event = root.as_object().if_contains("event"); event && event->as_string() == "error")
        throw_okx_error(integer(root.at("code")));
    if (!root.as_object().contains("op")) {
        Order temp{std::move(spare_id_)};
        const auto event = apply_order_message(gateway_.api_.market, gateway_.orders_, root,
            [&](const ManagedOrder& entry) { hooks.order(*this, entry); }, temp);
        spare_id_ = std::move(temp.id);
        if (event == OrderEvent::subscribe) subscribed_ = true;
        return;
    }
    const auto req = str(root,"id");
    if (batch_.count && req == std::string_view(batch_.request.data(), batch_.request.size())) {
        const auto completed = batch_;
        const auto ids = std::span(completed.ids).first(completed.count);
        auto result = batch_result(root, ids);
        auto* in = root.as_object().if_contains("inTime");
        auto* out = root.as_object().if_contains("outTime");
        const auto received = in ? integer(*in) : 0;
        const auto sent = out ? integer(*out) : 0;
        pending_.finish_batch();
        batch_.count = 0;
        if (result.error) gateway_.recovery_required_ = true;
        for (std::size_t i = 0; i < ids.size(); ++i) {
            if (!result.codes[i]) ack(hooks, Action::cancel, ids[i], received, sent);
            else if (hooks.cancel_error) hooks.cancel_error(*this, ids[i], result.codes[i]);
        }
        if (result.error) throw_okx_error(result.error);
        return;
    }
    if (!pending_.contains(req)) return; // An already handled response.
    const auto action = req.front() == 'p' ? Action::place : Action::cancel;
    require(str(root, "op") == operation(action), "wrong WS response operation");
    const auto id = req.substr(1);
    auto& entry = gateway_.orders_.at(id);
    try {
        validate_okx_ack(root, id);
    } catch (const Refused&) {
        // An error on a cancel must never close the order. A conflicting live
        // update or missing correlation also requires REST reconciliation.
        auto* rows = root.as_object().if_contains("data");
        if (action == Action::place && entry.report.state == State::unknown &&
            rows && rows->is_array() && rows->as_array().size() == 1 &&
            rows->at(0).is_object() && rows->at(0).as_object().contains("clOrdId") &&
            str(rows->at(0), "clOrdId") == id) {
            gateway_.orders_.apply(entry.order, {State::rejected, 0});
            pending_.finish(req);
        }
        throw;
    }
    auto in = root.as_object().if_contains("inTime");
    auto out = root.as_object().if_contains("outTime");
    const auto received = in ? integer(*in) : 0;
    const auto sent = out ? integer(*out) : 0;
    pending_.finish(req);
    if (action == Action::place) gateway_.orders_.apply(entry.order, {State::accepted, 0});
    ack(hooks, action, id, received, sent);
} catch (...) {
    // Applies to custom executors as well as the built-in network session.
    // Targeted cancellation remains possible while new placement is paused.
    gateway_.recovery_required_=true;
    throw;
}
} // namespace dt
