#include "infra/metrics/contention.hpp"
using namespace dt;
using namespace std::chrono_literals;
int main() {
    profile::Contention stats,all;
    profile::FrameWindow prior;
    auto t=Clock::now();
    prior.finish(t,t+20us,true);
    stats.quote(prior,t+30us);
    stats.quote(prior,t+30us+1ns);
    prior.finish(t,t+21us,false);
    stats.quote(prior,t+22us);
    all.merge(stats);
    if (all.quotes!=3 || all.after_depth!=2 || all.upper.count()!=1 || all.upper.maximum()!=20000) return 1;
}
