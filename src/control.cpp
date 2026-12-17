#include "control.hpp"
#include <charconv>
#include <poll.h>
#include <sstream>
#include <syncstream>
#include <iostream>
#include <unistd.h>
namespace dt::strategy {
std::optional<Addressed> parse_command(std::string_view line) {
    std::istringstream in{std::string(line)};
    Addressed a;
    auto& c=a.cmd;
    std::string verb,extra;
    if (!(in>>a.base)) return {};
    if (a.base=="stop" || a.base=="resume") {
        c.kind=a.base=="stop" ? CommandKind::stop : CommandKind::resume;
        a.base.clear();
    } else if (!(in>>verb)) return {};
    else if (verb=="submit") {
        c.kind=CommandKind::submit;
        std::string algo,side,qty,limit;
        if (!(in>>c.id>>algo>>side>>qty>>limit>>c.duration_ms) || !c.id || !c.duration_ms ||
            c.duration_ms>86400000 || (side!="sell" && side!="buy") ||
            parse_amount(qty,c.quantity)!=AmountError::none || !c.quantity ||
            parse_amount(limit,c.limit)!=AmountError::none || !c.limit) return {};
        c.side=side=="buy" ? Side::buy : Side::sell;
        if (algo=="twap") {
            if (!(in>>c.slices>>c.sweep) || !c.slices || c.slices>safety::children) return {};
        } else if (algo=="iceberg") {
            c.algo=Algorithm::iceberg;
            std::string display;
            if (!(in>>display>>c.ticks) || !c.ticks || parse_amount(display,c.display)!=AmountError::none ||
                !c.display) return {};
        } else return {};
    } else if (verb=="cancel") {
        c.kind=CommandKind::cancel;
        if (!(in>>c.id) || !c.id) return {};
    } else if (verb=="set") {
        c.kind=CommandKind::parameter;
        std::string kv;
        if (!(in>>kv)) return {};
        auto at=kv.find('=');
        if (at>=sizeof(c.key) || !at) return {};
        kv.copy(c.key,at);
        auto end=kv.data()+kv.size();
        auto result=std::from_chars(kv.data()+at+1,end,c.value);
        if (result.ec!=std::errc{} || result.ptr!=end) return {};
    } else return {};
    if (in>>extra) return {};
    return a;
}

void Control::send(const std::string& line) {
    auto parsed=parse_command(line);
    bool routed=false;
    if (parsed) {
        auto& c=parsed->cmd;
        std::lock_guard guard(mutex_);
        if (c.kind==CommandKind::stop) kill_.pause();
        for (auto& target:targets_) {
            if (!parsed->base.empty() && parsed->base!=target.name) continue;
            boost::asio::post(*target.io,[apply=target.apply,c]{apply(c);});
            routed=true;
        }
    }
    if (!routed) std::osyncstream(std::cerr)<<"CONTROL rejected\n";
}
void Control::read(std::stop_token stop) {
    std::string line;
    bool full=false;
    while (!stop.stop_requested()) {
        bool ready;
        {std::lock_guard guard(mutex_);ready=targets_.size()==expected_;}
        if (!ready) {std::this_thread::sleep_for(std::chrono::milliseconds(20));continue;}
        pollfd fd{STDIN_FILENO,POLLIN,0};
        if (::poll(&fd,1,50)<=0) continue;
        char buf[256];
        auto n=::read(fd.fd,buf,sizeof buf);
        if (n<=0) {if (!line.empty() && !full) send(line);return;}
        for (auto ch:std::string_view(buf,n)) {
            if (ch=='\n') {
                if (!full) send(line);
                else std::osyncstream(std::cerr)<<"CONTROL line too long\n";
                line.clear();
                full=false;
            } else if (line.size()<512 && ch) line+=ch;
            else full=true;
        }
    }
}
} // namespace dt::strategy
