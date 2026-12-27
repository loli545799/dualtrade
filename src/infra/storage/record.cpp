#include "record.hpp"
#include "strategy/strategy_registry.hpp"
#include <filesystem>
#include <deque>
#include <iostream>
#include <syncstream>

namespace dt::strategy {
Recorder::Recorder(const std::string& dir,unsigned worker) {
    namespace fs=std::filesystem;
    fs::create_directories(dir);
    auto path=fs::path(dir)/("worker-"+std::to_string(worker)+".dts");
    if (fs::exists(path)) throw ApiError("recording already exists");
    out_.open(path,std::ios::binary);
    if (!out_) throw ApiError("cannot create recording");
    writer_=std::jthread([this](std::stop_token stop){write(stop);});
}
void Recorder::write(std::stop_token stop) {
    for (;;) {
        Record row;
        bool closing=stop.stop_requested();
        if (ring_.try_pop(row)) {
            row.checksum=row.hash();
            out_.write(reinterpret_cast<const char*>(&row),sizeof row);
        } else if (closing) break;
        else std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}
Recorder::~Recorder() {
    if (writer_.joinable()) {writer_.request_stop(); writer_.join();}
}
std::uint64_t Recorder::finish() {
    writer_.request_stop();
    writer_.join();
    Record footer{++serial_,{},0,Tag::end};
    std::memcpy(footer.data.data(),&dropped_,sizeof dropped_);
    footer.checksum=footer.hash();
    out_.write(reinterpret_cast<const char*>(&footer),sizeof footer);
    out_.close();
    if (!out_) throw ApiError("recording write failed");
    return dropped_;
}
void Capture::setup(const Market& m,Rules r,Parameters p) {
    Setup config{r,p,m.venue,m.live_data(),{}};
    std::memcpy(config.base,m.base.data(),m.base.size());
    recorder->push(index,Tag::setup,{},config);
}
void Capture::levels(const BookUpdate& u) noexcept {
    if (!recorder) return;
    Depth header{u.snapshot,u.previous,u.next,u.timestamp,u.received,unsigned(u.bids.size()),unsigned(u.asks.size())};
    recorder->push(index,Tag::depth,u.received,header);
    for (auto l:u.bids) recorder->push(index,Tag::bid,u.received,l);
    for (auto l:u.asks) recorder->push(index,Tag::ask,u.received,l);
}
void Capture::child(Id id,const Order& o,Block result,Time t) noexcept {
    if (!recorder) return;
    Submission sub{id,o.parent,{o.side,o.price,o.size,o.type},{},result};
    if (result==Block::none || result==Block::unknown) std::memcpy(sub.client,o.id.data(),o.id.size());
    recorder->push(index,Tag::child,t,sub);
}

namespace {
struct Reader {
    std::ifstream in;
    std::uint64_t serial{};
    explicit Reader(const std::string& path):in(path,std::ios::binary) {
        // A dropped row leaves a serial gap. Check the checksummed footer
        // of a lossy recording before walking that incomplete stream.
        Record end;
        in.seekg(0,std::ios::end);
        const auto bytes=in.tellg();
        if (bytes<std::streamoff(sizeof end) || bytes%sizeof end) throw ApiError("incomplete or corrupt recording");
        in.seekg(-std::streamoff(sizeof end),std::ios::end);
        if (!in.read(reinterpret_cast<char*>(&end),sizeof end) || end.tag!=Tag::end || end.checksum!=end.hash())
            throw ApiError("incomplete or corrupt recording");
        const auto lost=end.get<std::uint64_t>();
        if (end.serial<lost || end.serial-lost!=std::uint64_t(bytes)/sizeof end)
            throw ApiError("incomplete or corrupt recording");
        if (lost) throw ApiError("recording lost "+std::to_string(lost)+" records");
        in.seekg(0);
    }
    Record take() {
        Record row;
        if (!in.read(reinterpret_cast<char*>(&row),sizeof row) || row.serial!=++serial ||
            row.checksum!=row.hash() || row.symbol>=32) throw ApiError("incomplete or corrupt recording");
        return row;
    }
    template<class T> T expect(Tag tag,unsigned symbol) {
        auto row=take();
        if (row.tag!=tag || row.symbol!=symbol) throw ApiError("unexpected strategy record");
        return row.get<T>();
    }
};
template<class S> struct Playback {
    Market market;
    Dispatcher<S> d;
    Id accepted{},rejected{};
    void child(Submission sub) {
        if (sub.result==Block::none || sub.result==Block::unknown) {
            if (sub.id && sub.id!=++accepted) throw ApiError("child ID mismatch");
        } else if (sub.id!=rejected_id(++rejected)) throw ApiError("rejected child ID mismatch");
    }
    explicit Playback(const Setup& setup)
        :market(setup.live ? Market(setup.venue,setup.base).public_feed() : Market(setup.venue,setup.base)),
         d(market,setup.rules,setup.params) {}
    void depth(Reader& file,const Record& row) {
        auto h=row.get<Depth>();
        if (h.bids>800 || h.asks>800) throw ApiError("invalid recorded depth");
        std::array<Level,800> bid,ask;
        for (unsigned i=0;i<h.bids;++i) bid[i]=file.expect<Level>(Tag::bid,row.symbol);
        for (unsigned i=0;i<h.asks;++i) ask[i]=file.expect<Level>(Tag::ask,row.symbol);
        auto update=BookUpdate{market,h.snapshot,h.previous,h.next,h.ts,{bid.data(),h.bids},{ask.data(),h.asks},h.read};
        auto result=d.book.try_levels_at(update,row.at);
        if (result==BookEvent::gap || result==BookEvent::malformed)
            throw ApiError("invalid recorded depth sequence");
    }
    void dispatch(Reader& file,const Record& row) {
        auto v=row.get<View>();
        if (v.working>d.working.size()) throw ApiError("invalid order count");
        d.quote=v.quote;
        if (d.quote.bid) d.quote.source=market.key();
        d.position=v.position;
        d.status=v.status;
        d.active=v.working;
        for (unsigned i=0;i<v.working;++i) d.working[i]=file.expect<WorkingOrder>(Tag::working,row.symbol);
        auto event=file.take();
        if (event.symbol!=row.symbol || event.at!=row.at) throw ApiError("event mismatch");
        auto invoke=[&]<std::size_t... I>(std::index_sequence<I...>) {
            auto send=[&]<class T>() {
                auto data=event.get<T>();
                if constexpr (std::same_as<T,Quote> || std::same_as<T,Trade>) data.source=market.key();
                d.deliver(data,event.at,nullptr);
            };
            return ((unsigned(event.tag)==I && (send.template operator()<std::variant_alternative_t<I,Input>>(),true)) || ...);
        };
        if (!invoke(std::make_index_sequence<std::variant_size_v<Input>>{})) throw ApiError("unknown event");
    }
};
template<class S> void compare(const std::string& path,std::ostream& out) {
    Reader file(path);
    std::array<std::unique_ptr<Playback<S>>,32> streams;
    std::uint64_t events{},intents{},hash=1469598103934665603ULL;
    for (;;) {
        auto row=file.take();
        auto& stream=streams[row.symbol];
        if (row.tag==Tag::end) {
            if (row.get<std::uint64_t>() || !events || file.in.peek()!=EOF) throw ApiError("lossy recording");
            break;
        }
        if (row.tag==Tag::setup && !stream) stream=std::make_unique<Playback<S>>(row.get<Setup>());
        else if (!stream) throw ApiError("missing strategy configuration");
        else if (row.tag==Tag::depth) stream->depth(file,row);
        else if (row.tag==Tag::view) {
            stream->dispatch(file,row);
            ++events;
            for (auto& intent:stream->d.intents.values()) {
                auto words=canonical(intent);
                if (words!=file.expect<Words>(Tag::intent,row.symbol)) throw ApiError("intent mismatch");
                for (auto word:words) hash=(hash^word)*1099511628211ULL;
                ++intents;
            }
        } else if (row.tag==Tag::child) stream->child(row.get<Submission>());
        else throw ApiError("extra event or missing intent");
    }
    out<<"REPLAY strategy="<<S::name<<" events="<<events<<" intents="<<intents
       <<" hash="<<hash<<" mismatches=0\n";
}
}
void replay(const std::string& path,std::string_view name,std::ostream& out) {
    if (!Registry::visit(name,[&]<class S>{compare<S>(path,out);})) throw ApiError("unknown replay strategy");
}
} // namespace dt::strategy
