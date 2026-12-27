#include "dualtrade/runner.hpp"
#include "adapters/adapter_support.hpp"
#include "adapters/wire.hpp"

namespace dt {
void Reconcile::read(const Market& market,const Keys& keys,std::int64_t offset,Transport& http) {
    auto get=[&](Action action,const Order& order) {
        auto request=sign(market,keys,action,order,now_ms()+offset);
        if (request.method!="GET") throw ApiError("expected read-only reconciliation");
        auto reply=http.send(request);
        // Do not issue the next GET (or a shutdown POST) after throttling.
        protocol::check_status(reply);
        boost::system::error_code ec;
        auto root=json::parse(reply.body,ec);
        auto limited=[](const json::value& value,std::string_view key) {
            std::int64_t code;
            return wire::integer(wire::field(value,key),code) && (code==50011 || code==50061);
        };
        auto row=wire::single(root);
        if (!ec && (limited(root,"code") || (row && limited(*row,"sCode"))))
            throw Throttled("OKX reconciliation throttled");
        return reply;
    };
    pending=get(Action::pending,{});
    replies.clear();
    for (auto& order:active) replies.push_back(get(Action::query,order));
}
void RecoveryGate::disconnect() {
    ++connection_; // Independent of repeated GETs within the same socket.
    ++generation_;
    subscribed_=false;
    gateway_.recovery_required_=true;
}
Reconcile RecoveryGate::subscribed() {
    subscribed_=true;
    gateway_.recovery_required_=true;
    return {++generation_,gateway_.orders_.active(),{},{}};
}
bool RecoveryGate::complete(const Reconcile& batch) {
    if (!current(batch)) return false;
    ++generation_;
    if (batch.active.size()!=batch.replies.size()) throw ApiError("incomplete reconciliation");
    const auto& market=gateway_.api_.market;
    auto& oms=gateway_.orders_;
    apply_pending(market,oms,batch.pending,{});
    for (unsigned i=0;i<batch.active.size();++i) {
        const auto& order=batch.active[i];
        auto report=parse_report(market,Action::query,order,batch.replies[i]);
        auto known=oms.at(order.id).report;
        if (terminal(known.state)) continue;
        if (report.state==State::unknown || report.state==State::accepted || report.filled<known.filled)
            throw ApiError("inconclusive reconciliation");
        oms.apply(order,report);
    }
    for (const auto& o:oms.active())
        if (oms.at(o.id).report.state==State::unknown) throw ApiError("unresolved order");
    gateway_.recovery_required_=false;
    return true;
}
bool DemoCycle::quote(WsOrders& ws,const Quote& q) {
    if (stopping_ || attempted_ || !gate.ready() || !ws.ready() || gateway_.orders_.active_size()) return false;
    const auto& rules=gateway_.rules_;
    auto order=sample_order(gateway_.api_.market,rules,q,id_);
    if (!risk_.admit(index_,gross(order.price,order.size,rules.contract),Clock::now())) return false;
    attempted_=true;
    ws.place(order,q);
    return true;
}
void DemoCycle::settle(const ManagedOrder& entry) {
    if (closed_ || !terminal(entry.report.state)) return;
    risk_.settle(index_,gross(entry.order.price,entry.report.filled,gateway_.rules_.contract),
                 entry.report.state);
    closed_=true;
}

void DemoCycle::reconcile(WsOrders& ws) {
    if (!attempted_ || closed_ || stopping_) return;
    const auto* entry=gateway_.orders_.find(id_);
    if (!entry) return;
    settle(*entry);
    auto state=entry->report.state;
    if ((state==State::live || state==State::partial) && gate.ready() && ws.ready() &&
        canceled_on_!=gate.connection()) {
        // Mark before enqueue. A failed notification can still mean sent.
        canceled_on_=gate.connection();
        ws.cancel(id_);
    }
}

bool throttled(std::exception_ptr error) noexcept {
    if (!error) return false;
    try {std::rethrow_exception(error);}
    catch (const Throttled&) {return true;}
    catch (...) {return false;}
}

bool cancel_uncertain(std::exception_ptr error) noexcept {
    if (!error) return false;
    try {std::rethrow_exception(error);}
    catch (const CancelUnconfirmed&) {return true;}
    catch (...) {return false;}
}

std::optional<CloseOrder> DemoCycle::stop(std::exception_ptr reason,bool retry_limit) {
    if (stopping_) return {};
    stopping_=true;
    if (!attempted_ || closed_) return {};
    gate.disconnect();
    const auto* entry=gateway_.orders_.find(id_);
    if (!entry) return {};
    settle(*entry);
    if (closed_ || (!retry_limit && throttled(reason))) return {};
    return CloseOrder{entry->order,entry->report,canceled_on_!=0};
}

Report CloseOrder::execute(Gateway& rest) const {
    if (terminal(previous.state)) return previous;
    // Seed the isolated REST owner with the last fill watermark. Do not
    // accept a terminal reply that would silently discard a partial fill.
    if (!rest.orders().find(order.id)) rest.orders().apply(order,previous);
    if (check_first) {
        try {
            auto current=rest.query(order);
            if (terminal(current.state)) return current;
        } catch (const Throttled&) {throw;}
        catch (const std::exception&) {
            // An absent order is ambiguous. One targeted cancel remains
            // possible, never a new placement or a blind transport retry.
        }
    }
    // Gateway::cancel sends one POST. Only GET is retried for confirmation.
    auto result=rest.cancel(order,previous);
    if (!terminal(result.state)) {
        auto known=rest.orders().at(order.id).report;
        return {State::unknown,std::max(known.filled,result.filled)};
    }
    return result;
}

void DemoCycle::complete_close(Report result) {
    if (!stopping_ || !attempted_ || closed_) return;
    auto& oms=gateway_.orders_;
    const auto& entry=oms.at(id_);
    if (result.filled>entry.report.filled && result.state==State::unknown &&
        result.filled<entry.order.size) result.state=State::partial;
    if (result.state!=State::unknown) oms.apply(entry.order,result);
    settle(entry);
}
} // namespace dt
