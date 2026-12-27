#include "trading/algo/parent.hpp"
#include "../../strategies/twap_once.hpp"
#include "../../strategies/imbalance.hpp"
#include "fixtures/count_allocations.hpp"
#include <random>
using namespace dt;
using namespace dt::strategy;
using namespace std::chrono_literals;
#define CHECK(x) do {if (!(x)) std::abort();} while(false)
static_assert(Books<Imbalance> && Trades<Imbalance>);
int main() {
    Rules r{unit,unit,unit,200*unit};
    Quote q{10*unit,11*unit,unit,unit};
    Time start=Time{}+1s;
    ParentRequest request{1,Algorithm::twap,Side::buy,12*unit,10*unit,3*unit,start,start+4s,4,1,false};
    std::mt19937 gen(71);
    Count alloc;
    count(alloc,[&] {
        Parent single{request};
        CHECK(single.plan(start-1ns,q,r).action==Plan::wait && single.phase==Phase::pending);
        single.placed(1,single.plan(start,q,r));
        Report first{State::partial,unit,10*unit,10*unit,unit,-1};
        first.fee_ccy="BTC";
        CHECK(single.update(1,{},first));
        Report mixed{State::partial,2*unit,10*unit,10*unit,unit,-2};
        mixed.fee_ccy="USDT";
        CHECK(!single.update(1,first,mixed) && single.fee==-1 && single.filled==unit);
        for (unsigned round=0;round<2000;++round) {
            Parents parents;
            request.algo=round%2 ? Algorithm::twap : Algorithm::iceberg;
            auto* p=parents.submit(request,q,r,start);
            CHECK(p && !parents.submit(request,q,r,start));
            for (int j=0;j<4 && p->phase!=Phase::done;++j) {
                auto t=start+j*1s;
                auto plan=p->plan(t,q,r);
                CHECK(plan.action==Plan::place);
                p->placed(j+1,plan);
                p->phase=Phase::paused;
                CHECK(p->plan(t,q,r).action==Plan::wait);
                CHECK(p->update(j+1,{},{}));
                CHECK(p->working+p->filled<=request.quantity);
                p->phase=Phase::working;
                Report old;
                auto n=gen()%(plan.order.size/unit+1);
                for (unsigned k=1;k<=n;++k) {
                    Report next{State::partial,k*unit,10*unit,10*unit,unit,-Fixed(k)};
                    CHECK(p->update(j+1,old,next));
                    CHECK(p->update(j+1,next,next) && !p->update(j+1,next,old));
                    old=next;
                    CHECK(p->working+p->filled<=request.quantity);
                    CHECK(p->event(ParentKind::progress).average==10*unit && p->fee==-p->filled/unit);
                }
                if (j==3) p->stop(Reason::canceled);
                auto end=old;
                end.state=old.filled==plan.order.size ? State::filled : State::canceled;
                CHECK(p->update(j+1,old,end) && !p->update(j+1,old,end));
                CHECK(!p->working && p->filled<=request.quantity);
            }
            CHECK(p->phase==Phase::done);
        }
    });
    CHECK(!alloc.calls);
}
