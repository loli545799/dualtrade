#pragma once
#include <algorithm>
#include <cerrno>
#include <sched.h>
#include <span>
#include <stdexcept>
#include <system_error>
#include <vector>

namespace dt::profile {
inline cpu_set_t affinity() {
    cpu_set_t mask;
    if (::sched_getaffinity(0,sizeof(mask),&mask))
        throw std::system_error(errno,std::generic_category(),"read CPU mask");
    return mask;
}
inline void bind_mask(const cpu_set_t& mask) {
    if (::sched_setaffinity(0,sizeof(mask),&mask))
        throw std::system_error(errno,std::generic_category(),"set CPU mask");
}
inline void require_pinned() {
    auto mask=affinity();
    if (CPU_COUNT(&mask)!=1)
        throw std::invalid_argument("--busy-poll requires a single pinned CPU (taskset -c CPU)");
}
inline void pin(int cpu) {
    if (cpu<0 || cpu>=CPU_SETSIZE) throw std::invalid_argument("invalid CPU id");
    cpu_set_t target;
    CPU_ZERO(&target);
    CPU_SET(cpu,&target);
    bind_mask(target);
}
inline std::vector<int> select_cpus(const cpu_set_t& mask,unsigned workers,
                                    std::span<const int> requested={},bool zero_last=true) {
    std::vector<int> cpus;
    if (!requested.empty()) {
        if (requested.size()!=workers) throw std::invalid_argument("CPU count must match workers");
        for (int cpu:requested) {
            if (cpu<0 || cpu>=CPU_SETSIZE || !CPU_ISSET(cpu,&mask))
                throw std::invalid_argument("CPU outside allowed mask");
            if (std::find(cpus.begin(),cpus.end(),cpu)!=cpus.end())
                throw std::invalid_argument("duplicate CPU");
            cpus.push_back(cpu);
        }
        return cpus;
    }
    for (int cpu=zero_last ? 1 : 0;cpu<CPU_SETSIZE && cpus.size()<workers;++cpu)
        if (CPU_ISSET(cpu,&mask)) cpus.push_back(cpu);
    if (zero_last && cpus.size()<workers && CPU_ISSET(0,&mask)) cpus.push_back(0);
    if (cpus.size()!=workers) throw std::invalid_argument("insufficient CPUs for --pin");
    return cpus;
}
inline std::vector<int> allowed_cpus(unsigned threads) {
    // Replay uses the allowed CPU list in numeric order, including CPU 0.
    return select_cpus(affinity(),threads,{},false);
}
inline cpu_set_t helper_mask(cpu_set_t original,std::span<const int> workers) {
    auto spare=original;
    for (int cpu:workers) CPU_CLR(cpu,&spare);
    return CPU_COUNT(&spare) ? spare : original;
}
} // namespace dt::profile
