#pragma once
#include "market/twin.hpp"
#include "dualtrade/strategy.hpp"
#include <syncstream>

namespace dt::strategy {
template<class E,class Emit>
Merge accept_snapshot(Twin<Quote>& stream,Channel channel,unsigned source,const Quote& q,
                      Time read,E& engine,std::ostream& log,Emit emit) {
    auto before=stream.epochs();
    return stream.accept(source,q.sequence,{},false,read,q,[&](const Quote& value,Time at) {
        if (stream.epochs()==before) return emit(value,at,false);
        ++engine.metrics.epochs;
        if (engine.observing) {
            engine.now=value.received;
            engine.defer(FeedStatus{channel,Health::resync,value.received});
            // BBO refresh drains both transitions against the new quote.
            // A book is live only after the new levels have been validated.
            if (channel==Channel::books) engine.drain();
        }
        auto ok=emit(value,at,true);
        // Keep logging outside the decision and the first data callback.
        std::osyncstream(log)<<"EPOCH "<<engine.d.market.symbol
            <<" channel="<<(channel==Channel::bbo ? "bbo" : "books5")
            <<" epoch="<<stream.epochs()<<" seq="<<value.sequence<<" ts="<<value.exchange_ms<<'\n';
        return ok;
    });
}
} // namespace dt::strategy
