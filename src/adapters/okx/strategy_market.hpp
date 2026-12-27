#pragma once
#include "strategy/strategy_engine.hpp"
#include "strategy/strategy_snapshot.hpp"
#include "signal_warmup.hpp"
#include "books5.hpp"
#include <iostream>

namespace dt::strategy {
// One instance per symbol. Transport owners pass the complete raw message.
template<Strategy S,class Port> struct MarketFlow {
    const Market& market;
    Engine<S,Port>& engine;
    Port& port;
    profile::FrameWindow& window;
    Twin<Quote> bbo,five;
    bool shallow;
    std::optional<SignalWarmup> warmer;
    Twin<BookPacket,16> books;
    Twin<Trade> prints;
    BookPacket packet{};
    std::array<TradeTape,2> tape;
    MarketFlow(Engine<S,Port>& owner,profile::FrameWindow& prior,unsigned sources,bool use_five)
        :market(owner.d.market),engine(owner),port(owner.port),window(prior),
         bbo(sources),five(sources),shallow(use_five),
         books((Books<S> || Port::paper) && !shallow ? sources : 1),
         prints(Trades<S> || Port::paper ? sources : 1),tape{TradeTape(market),TradeTape(market)} {}
    WireStatus quote(unsigned i,std::string_view msg,Time t0) {
        Quote q;
        auto result=try_quote(market,msg,q);
        if (result!=WireStatus::ok) return result;
        accept_snapshot(bbo,Channel::bbo,i,q,t0,engine,std::cerr,[&](const Quote& value,Time read,bool epoch) {
            if (engine.observing) {
                engine.metrics.contention.quote(window,read);
                engine.quote(value,value.received,read,window.end,epoch);
                if (warmer) warmer->remember(msg);
            } else engine.d.quote=value;
            return true;
        });
        return result;
    }
    WireStatus book(unsigned i,std::string_view msg,Time t0) {
        auto result=shallow ? scan::five(market,msg,packet,t0) : decode_book(market,msg,packet,t0);
        if (result!=WireStatus::ok) return result;
        auto consume=[&](const BookPacket& p,Time read,bool epoch=false) {
                engine.tape.levels(p.view(market));
                auto event=engine.d.book.try_levels(p.view(market));
                if (event==BookEvent::gap || event==BookEvent::malformed) return false;
                if (event==BookEvent::heartbeat) return true;
                if constexpr (Port::paper) port.on_book(engine.d.book,event);
                if (engine.observing) {
                    engine.now=Clock::now();
                    if (epoch || (event==BookEvent::snapshot && !shallow)) {
                        if (!epoch) engine.defer(FeedStatus{Channel::books,Health::resync,engine.now});
                        engine.defer(FeedStatus{Channel::books,Health::live,engine.now});
                        engine.drain();
                    }
                    engine.callback(event,p.na+p.nb);
                    engine.drain();
                    auto& stats=engine.metrics.contention;
                    stats.depth.add(nanos(Clock::now()-read));
                    stats.bytes.add(msg.size());
                }
                return true;
        };
        Merge merged;
        if (shallow) {
            Quote stamp{};
            stamp.exchange_ms=packet.ts;
            stamp.sequence=packet.next;
            stamp.received=t0;
            merged=accept_snapshot(five,Channel::books,i,stamp,t0,engine,std::cerr,[&](const Quote&,Time read,bool epoch){
                return consume(packet,read,epoch);
            });
        } else merged=books.accept(i,packet.next,packet.snapshot ? std::nullopt :
            std::optional<std::uint64_t>(packet.prev),packet.snapshot,t0,packet,consume);
        return merged==Merge::more ? result : WireStatus::gap;
    }
    WireStatus trade(unsigned i,std::string_view msg,Time) {
        std::span<const Trade> batch;
        auto status=tape[i].try_apply(msg,batch);
        if (status!=WireStatus::ok) return status;
        for (const auto& t:batch) {
            auto result=prints.accept(i,t.id,{},false,Clock::now(),t,[&](const Trade& row,Time) {
                if (engine.observing) {
                    engine.now=Clock::now();
                    if constexpr (Port::paper) port.on_trade(row);
                    engine.collect();
                    engine.callback(row);
                    engine.drain();
                }
                return true;
            });
            if (result!=Merge::more) return WireStatus::gap;
        }
        return status;
    }
};
} // namespace dt::strategy
