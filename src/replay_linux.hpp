#pragma once
// Optional Linux measurement facilities, kept out of the trading library.
#include <array>
#include <cerrno>
#include <cstdint>
#include <linux/perf_event.h>
#include <sched.h>
#include <stdexcept>
#include <system_error>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <vector>

namespace dt::profile {
inline std::vector<int> allowed_cpus(unsigned threads) {
    cpu_set_t mask;
    if (::sched_getaffinity(0,sizeof(mask),&mask))
        throw std::system_error(errno,std::generic_category(),"read CPU mask");
    std::vector<int> cpus;
    for (int i=0; i<CPU_SETSIZE && cpus.size()<threads; ++i)
        if (CPU_ISSET(i,&mask)) cpus.push_back(i);
    if (cpus.size()!=threads) throw std::runtime_error("insufficient CPUs for --pin");
    return cpus;
}

inline void pin(int cpu) {
    cpu_set_t target;
    CPU_ZERO(&target);
    CPU_SET(cpu,&target);
    if (::sched_setaffinity(0,sizeof(target),&target))
        throw std::system_error(errno,std::generic_category(),"pin replay thread");
}

// A single group on the calling thread avoids mixing different sampling
// windows. Never silently substitute wall-clock estimates for PMU counts.
class Counters {
    std::array<int,4> fd_{{-1,-1,-1,-1}};
public:
    Counters() = default;
    Counters(const Counters&) = delete;
    Counters& operator=(const Counters&) = delete;
    ~Counters() { for (auto fd:fd_) if (fd>=0) ::close(fd); }
    void start() {
        constexpr std::array configs{PERF_COUNT_HW_CPU_CYCLES,PERF_COUNT_HW_INSTRUCTIONS,
                                     PERF_COUNT_HW_BRANCH_MISSES,PERF_COUNT_HW_CACHE_MISSES};
        for (std::size_t i=0;i<configs.size();++i) {
            perf_event_attr attr{};
            attr.type=PERF_TYPE_HARDWARE;
            attr.size=sizeof(attr);
            attr.config=configs[i];
            attr.disabled=1;
            attr.exclude_kernel=1;
            attr.exclude_hv=1;
            attr.read_format=PERF_FORMAT_GROUP|PERF_FORMAT_TOTAL_TIME_ENABLED|PERF_FORMAT_TOTAL_TIME_RUNNING;
            fd_[i]=static_cast<int>(::syscall(SYS_perf_event_open,&attr,0,-1,fd_[0],PERF_FLAG_FD_CLOEXEC));
            if (fd_[i]<0) throw std::system_error(errno,std::generic_category(),"perf_event_open");
        }
        if (::ioctl(fd_[0],PERF_EVENT_IOC_ENABLE,PERF_IOC_FLAG_GROUP)<0)
            throw std::system_error(errno,std::generic_category(),"enable counters");
    }
    struct Result {
        std::uint64_t count{}, enabled_ns{}, running_ns{};
        std::uint64_t cycles{}, instructions{}, branch_misses{}, cache_misses{};
    };
    Result finish() {
        if (::ioctl(fd_[0],PERF_EVENT_IOC_DISABLE,PERF_IOC_FLAG_GROUP)<0)
            throw std::system_error(errno,std::generic_category(),"disable counters");
        Result r;
        if (::read(fd_[0],&r,sizeof(r))!=sizeof(r) || r.count!=fd_.size() ||
            !r.running_ns || r.running_ns!=r.enabled_ns || !r.cycles)
            throw std::runtime_error("PMU incomplete or multiplexed; run again without --perf");
        return r;
    }
};
} // namespace dt::profile
