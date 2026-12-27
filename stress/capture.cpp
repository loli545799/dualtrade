#include "capture.hpp"
#include "adapters/okx/okx_group.hpp"
#include "runtime/affinity.hpp"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <thread>

namespace {
using namespace dt;
using namespace lab;
namespace ws=dt::okstream;
// One producer, one writer. Publish the slot only after copying the full frame.
struct Capture {
    struct Slot {Header header; char data[max_frame];};
    static constexpr unsigned capacity=512;
    std::unique_ptr<Slot[]> ring=std::make_unique_for_overwrite<Slot[]>(capacity);
    alignas(64) std::atomic<unsigned> head{};
    alignas(64) std::atomic<unsigned> tail{};
    std::ofstream out;
    std::jthread writer;
    explicit Capture(const char* path):out(path,std::ios::binary) {
        if (!out) throw ApiError("cannot open new capture");
        writer=std::jthread([this](std::stop_token stop){
            profile::pin(0);
            for (;;) {
                unsigned i=head.load(std::memory_order_relaxed);
                bool done=stop.stop_requested();
                if (i==tail.load(std::memory_order_acquire)) {
                    if (done) return;
                    std::this_thread::sleep_for(1ms);
                    continue;
                }
                auto& slot=ring[i%capacity];
                auto& h=slot.header;
                h.checksum=checksum(h,{slot.data,h.size});
                out.write(reinterpret_cast<char*>(&h),sizeof h);
                out.write(slot.data,h.size);
                head.store(i+1,std::memory_order_release);
            }
        });
    }
    bool push(Timer::time_point at,unsigned s,unsigned c,unsigned src,std::string_view data={}) noexcept {
        auto i=tail.load(std::memory_order_relaxed);
        if (data.size()>max_frame || i-head.load(std::memory_order_acquire)>=capacity) return false;
        auto& row=ring[i%capacity];
        auto wall=std::chrono::system_clock::now().time_since_epoch();
        row.header={ns(at),std::chrono::duration_cast<std::chrono::nanoseconds>(wall).count(),
                    unsigned(data.size()),s,c,src};
        if (!data.empty()) std::memcpy(row.data,data.data(),data.size());
        tail.store(i+1,std::memory_order_release);
        return true;
    }
    void finish() {
        writer.request_stop();
        writer.join();
        out.close();
        if (!out) throw ApiError("capture write failed");
    }
};
}
int main(int argc,char** argv) try {
    if (argc!=3 || std::string_view(argv[1])!="--live-data" ||
        std::filesystem::path(argv[2]).extension()!=".dtr" || std::filesystem::exists(argv[2]))
        throw ApiError("expected --live-data NEW_FILE.dtr");
    Capture sink(argv[2]);
    std::vector<Market> markets;
    for (auto b:bases) markets.push_back(Market(Venue::okx_swap,std::string(b)).public_feed());
    net::Context ctx;
    ws::Group group(ctx,markets.front());
    std::array<bool,64> ready{};
    std::array<std::uint64_t,4> counts{};
    bool measuring=false;
    for (unsigned source=0;source<2;++source) for (unsigned symbol=0;symbol<8;++symbol)
        for (unsigned ch=0;ch<4;++ch) {
            auto& m=markets[symbol];
            if (!m.live_data()) throw ApiError("public market required");
            group.add(ch==3 ? "/ws/v5/business" : "/ws/v5/public",ws::subscribe(m,std::string(channels[ch])),
                [&,symbol,ch,source](std::string_view raw,auto at) {
                    if (!sink.push(at,symbol,ch,source,raw)) return ws::Flow::gap;
                    // Administrative notices (e.g. 64010 port migration) are
                    // recorded verbatim. Never retry subscription errors.
                    if (raw.find("\"event\":\"error\"")!=raw.npos) return ws::Flow::malformed;
                    if (raw.find("\"data\"")!=raw.npos) {
                        ready[(source*8+symbol)*4+ch]=true;
                        if (measuring) ++counts[ch];
                    }
                    return ws::Flow::more;
                });
        }
    auto poll=[&](auto until){
        ctx.io.restart();
        ctx.io.run_until(until);
        if (group.failure) std::rethrow_exception(group.failure);
        if (group.stopped) throw ApiError("capture interrupted");
    };
    for (auto& ch:group.channels) {
        group.launch(*ch);
        poll(Timer::now()+450ms);
    }
    auto limit=Timer::now()+60s;
    while (std::find(ready.begin(),ready.end(),false)!=ready.end()) {
        if (Timer::now()>=limit) throw ApiError("not all public streams have delivered data");
        poll(Timer::now()+100ms);
    }
    measuring=true;
    auto start=Timer::now();
    if (!sink.push(start,0,begin_window,0)) throw ApiError("full capture queue");
    std::cout<<"READY channels=64 start_ns="<<ns(start)<<std::endl;
    poll(start+600s);
    auto end=Timer::now();
    if (!sink.push(end,0,end_window,0)) throw ApiError("full capture queue");
    group.stop();
    ctx.io.restart();
    ctx.io.run();
    sink.finish();
    std::cout<<"CAPTURE duration_ns="<<ns(end)-ns(start);
    for (unsigned i=0;i<4;++i) std::cout<<' '<<channels[i]<<'='<<counts[i];
    std::cout<<" drops=0\n";
} catch (const std::exception& ex) {
    std::cerr<<"capture stopped: "<<ex.what()<<'\n';
    return 1;
}
