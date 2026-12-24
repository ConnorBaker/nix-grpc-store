// The Dispatcher driven through the calls its transports make, without gRPC.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <future>
#include <initializer_list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include <absl/base/thread_annotations.h>
#include <google/protobuf/unknown_field_set.h>

#include <sys/types.h>
#include <unistd.h>

#include "builder.hh"
#include "dispatcher.hh"
#include "executor.hh"
#include "logfmt.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"
#include "scheduler.hh"
#include "want.hh"

namespace {

using nix::remote::ClientMsgs;
using nix::remote::SchedCmd;
using nix::remote::SchedMsg;
using nix::remote::WorkerMsgs;
using nixgrpc::Dispatcher;
using nixgrpc::Metrics;

// The daemon's default --max-linger (Options::defaultMaxLinger).
constexpr double defaultCapMs = 600e3;

struct Farm
{
    nixgrpc::Metrics metrics{""};
    double nowMs = 0;
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x",
            .present = {},
            .lookupThreads = 0,
            .nowMs = [this] -> double { return nowMs; },
            .maxLingerMs = defaultCapMs},
        metrics};
    std::vector<std::string> sentTo;
    bool unplaceable = false;
    Dispatcher::ClientPtr client = disp.connectClient(
        [this](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_assigned()) {
                sentTo.push_back(msg.assigned().worker_addr());
            }
            unplaceable = unplaceable || msg.has_unplaceable();
            return true;
        },
        {});

    void hello(Dispatcher::Worker & session, const std::string & addr, uint32_t slots = 2, const std::string & system = "x")
    {
        nix::remote::WorkerMsgs msgs;
        auto * hel = msgs.add_msgs()->mutable_hello();
        hel->set_addr(addr);
        hel->add_systems(system);
        hel->set_max_jobs(slots);
        disp.workerMsgs(session, msgs);
    }

    // `older`: as a client that names the refused assignment in field 8,
    // read from the wire as the scheduler's stream reads it.
    void want(const std::string & drv, uint64_t refused = 0, bool older = false)
    {
        nix::remote::ClientMsgs msgs;
        auto * wnt = msgs.add_msgs()->mutable_want();
        wnt->set_drv_path(drv);
        wnt->set_system("x");
        if (older) {
            constexpr int olderRefusedField = 8;
            nix::remote::Want sent = *wnt;
            sent.mutable_unknown_fields()->AddVarint(olderRefusedField, refused);
            bool const parsed = wnt->ParseFromString(sent.SerializeAsString());
            assert(parsed);
        } else {
            wnt->set_refused(refused);
        }
        disp.clientMsgs(client, msgs);
    }

    // Another client asks to have its build kept (Want.linger_s), for
    // `lease` (Want.lease_id), and its stream ends.
    void wantKeptAndLeave(const std::string & drv, uint32_t lingerS, const std::string & lease = "")
    {
        auto const other = disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
        nix::remote::ClientMsgs msgs;
        auto * wnt = msgs.add_msgs()->mutable_want();
        wnt->set_drv_path(drv);
        wnt->set_system("x");
        wnt->set_linger_s(lingerS);
        wnt->set_lease_id(lease);
        disp.clientMsgs(other, msgs);
        disp.clientGone(other);
    }

    // The nix_grpc_sched_system series of the farm's one feature set, 0 if not exported.
    [[nodiscard]] auto series(const std::string & kind) const -> double
    {
        return metrics.schedSystemNow("x", "", kind).value_or(0);
    }
};

// What a worker session was told to expect.
struct Session
{
    bool alive = true;
    bool ended = false;
    std::vector<std::string> expected;
    std::vector<std::string> revoked;
    std::vector<bool> onceUncalled; // of each revoke
    uint64_t lastAssignId = 0;
    Dispatcher::Worker conn{
        .send = [this](const nix::remote::SchedCmd & cmd) -> bool {
            if (alive && cmd.has_revoke()) {
                revoked.push_back(cmd.revoke().drv_path());
                onceUncalled.push_back(cmd.revoke().once_uncalled());
            }
            if (alive && cmd.has_expect()) {
                expected.push_back(cmd.expect().drv_path());
                lastAssignId = cmd.expect().assign_id();
            }
            return alive;
        },
        .abort = [this] -> void { ended = true; },
        .id = {}};
};

// A session an Expect cannot be sent on is dropped and ended. Its transport
// reports the end later, after the worker has reconnected: that must not
// take the new session down.
void endOfADroppedSessionKeepsTheNewOne()
{
    Farm farm;
    Session dead;
    farm.hello(dead.conn, "w:1");
    dead.alive = false;
    farm.want("a.drv");

    Session fresh;
    farm.hello(fresh.conn, "w:1");
    assert(dead.ended);
    assert(fresh.expected == std::vector<std::string>{"a.drv"});

    farm.disp.workerGone(dead.conn);
    farm.want("b.drv");
    assert((fresh.expected == std::vector<std::string>{"a.drv", "b.drv"}));
    farm.disp.workerGone(fresh.conn);
}

// The derivation a dropped session was meant to get goes to another worker
// right away, not with the next event.
void dropPlacesItsWorkElsewhere()
{
    Farm farm;
    Session dead;
    Session other;
    constexpr uint32_t more = 4; // so the dead one is picked first
    farm.hello(dead.conn, "w:1", more);
    farm.hello(other.conn, "w:2");
    dead.alive = false;
    farm.want("a.drv");
    assert(other.expected == std::vector<std::string>{"a.drv"});
    farm.disp.workerGone(dead.conn);
    farm.disp.workerGone(other.conn);
}

// A worker that reconnects says Hello on a new session while its old one is
// still open here. The old session's end, reported later, must not take the
// new one down, and the Hello ends the old one.
void endOfAReplacedSessionKeepsTheNewOne()
{
    Farm farm;
    Session old;
    farm.hello(old.conn, "w:1");
    Session fresh;
    farm.hello(fresh.conn, "w:1");

    farm.disp.workerGone(old.conn);
    farm.want("a.drv");
    assert(fresh.expected == std::vector<std::string>{"a.drv"});
    assert(old.ended);
    farm.disp.workerGone(fresh.conn);
}

// What a replaced session still sends is older than the new session's Hello:
// a Load in it must not stop the worker from taking builds. It is refused.
void aReplacedSessionIsNoLongerHeard()
{
    Farm farm;
    Session old;
    farm.hello(old.conn, "w:1");
    Session fresh;
    farm.hello(fresh.conn, "w:1");

    nix::remote::WorkerMsgs late;
    late.add_msgs()->mutable_load()->set_draining(true);
    bool refused = false;
    try {
        farm.disp.workerMsgs(old.conn, late);
    } catch (std::exception &) {
        refused = true;
    }
    farm.want("a.drv");
    assert(fresh.expected == std::vector<std::string>{"a.drv"});
    assert(refused);
    farm.disp.workerGone(fresh.conn);
}

// Once the worker's current session has ended as well, what an earlier
// session still says changes nothing, and its end takes away nothing more.
// The worker's next Hello brings it back as it says, and a drv still wanted
// goes to it.
void testReplacedSessionAfterTheWorkerLeft()
{
    Farm farm;
    Session old;
    farm.hello(old.conn, "w:1");
    Session fresh;
    farm.hello(fresh.conn, "w:1");
    farm.want("a.drv");
    assert(fresh.expected == std::vector<std::string>{"a.drv"});
    farm.disp.workerGone(fresh.conn);
    assert(!farm.disp.membership()->contains("x"));

    nix::remote::WorkerMsgs late;
    late.add_msgs()->mutable_load()->set_draining(true);
    auto * done = late.add_msgs()->mutable_done();
    done->set_drv_path("a.drv");
    done->set_assign_id(fresh.lastAssignId);
    done->set_outcome(nix::remote::Done::BUILT);
    bool refused = false;
    try {
        farm.disp.workerMsgs(old.conn, late);
    } catch (std::exception &) {
        refused = true;
    }
    farm.disp.workerGone(old.conn);
    assert(!farm.disp.membership()->contains("x"));

    Session next;
    farm.hello(next.conn, "w:1");
    assert(farm.disp.membership()->at("x").size() == 1);
    assert(!farm.disp.membership()->at("x").front().draining);
    assert(next.expected == std::vector<std::string>{"a.drv"});
    assert((farm.sentTo == std::vector<std::string>{"w:1", "w:1"}));
    assert(refused);
    farm.disp.workerGone(next.conn);
}

// A builder that reconnects reports the build it still runs in its new
// session's Hello. The build stays there, although another worker has a free
// slot, and its client hears of no other placement. The new session's end
// holds the build for its return (Core::holdMs); then it goes to the other.
void aReconnectKeepsItsBuildUntilItsNewSessionEnds()
{
    Farm farm;
    Session old;
    constexpr uint32_t room = 3; // more than the other worker's: a.drv is placed here
    farm.hello(old.conn, "w:1", room);
    farm.want("a.drv");
    assert(old.expected == std::vector<std::string>{"a.drv"});
    Session other;
    farm.hello(other.conn, "w:2", 1);

    nix::remote::WorkerMsgs reconnect;
    auto * hel = reconnect.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(room);
    auto * running = hel->add_running();
    running->set_drv_path("a.drv");
    running->set_assign_id(old.lastAssignId);
    Session fresh;
    farm.disp.workerMsgs(fresh.conn, reconnect);
    assert(fresh.expected.empty()); // it runs there already
    farm.disp.workerGone(old.conn);
    assert(farm.disp.membership()->at("x").size() == 2);
    assert(other.expected.empty());
    assert(std::ranges::all_of(farm.sentTo, [](const std::string & addr) -> bool { return addr == "w:1"; }));

    farm.disp.workerGone(fresh.conn);
    assert(other.expected.empty());
    farm.nowMs = nixgrpc::sched::Core::holdMs;
    farm.disp.tick();
    assert(other.expected == std::vector<std::string>{"a.drv"});
    farm.disp.workerGone(other.conn);
}

// A worker session's send, which keeps what it is sent.
auto recordInto(std::vector<SchedCmd> & cmds) -> Dispatcher::WorkerSend
{
    return [&cmds](const SchedCmd & cmd) -> bool {
        cmds.push_back(cmd);
        return true;
    };
}

// A client's send, which keeps what it is sent.
auto recordMsgsInto(std::vector<SchedMsg> & msgs) -> Dispatcher::ClientSend
{
    return [&msgs](const SchedMsg & msg) -> bool {
        msgs.push_back(msg);
        return true;
    };
}

auto assigned(const std::vector<SchedMsg> & msgs) -> size_t
{
    return static_cast<size_t>(std::ranges::count_if(msgs, [](const SchedMsg & msg) -> bool { return msg.has_assigned(); }));
}

auto expectsIn(const std::vector<SchedCmd> & cmds) -> size_t
{
    return static_cast<size_t>(std::ranges::count_if(cmds, [](const SchedCmd & cmd) -> bool { return cmd.has_expect(); }));
}

// A builder's Hello (Builder::hello), for x86_64-linux.
auto helloFrom(const char * addr, unsigned maxJobs) -> WorkerMsgs
{
    WorkerMsgs msgs;
    auto * hel = msgs.add_msgs()->mutable_hello();
    hel->set_addr(addr);
    hel->add_systems("x86_64-linux");
    hel->set_max_jobs(maxJobs);
    return msgs;
}

auto wantOf(const char * drvPath, std::initializer_list<const char *> inputs = {}) -> ClientMsgs
{
    ClientMsgs msgs;
    auto * want = msgs.add_msgs()->mutable_want();
    want->set_drv_path(drvPath);
    for (const auto * input : inputs) {
        want->add_inputs(input);
    }
    return msgs;
}

// The x86_64-linux builders the scheduler counts as connected (and the
// balancer routes to, EDS).
auto connectedBuilders(const Dispatcher & disp) -> size_t
{
    auto const members = disp.membership();
    auto const iter = members->find("x86_64-linux");
    return iter == members->end() ? 0 : iter->second.size();
}

auto debugConfig() -> Dispatcher::Config
{
    return {.defaultSystem = "x86_64-linux", .present = {}, .lookupThreads = 0, .logLevel = nixgrpc::LogLevel::debug};
}

// A builder that reconnects says Hello on its new session while the scheduler
// still holds the old one, which ends only once the scheduler notices: a
// partition the builder's keepalive caught first, a rebooted host, a balancer
// pod gone. The old session's end must leave the builder connected, its build
// and new ones on the new session, whose end takes it away.
void testOldSessionEndKeepsTheReconnectedWorker()
{
    constexpr auto drvA = "/nix/store/00000000000000000000000000000000-a.drv";
    constexpr auto drvB = "/nix/store/11111111111111111111111111111111-b.drv";
    Metrics metrics{""};
    double now = 0;
    auto cfg = debugConfig();
    cfg.nowMs = [&now] -> double { return now; };
    Dispatcher disp(cfg, metrics);
    std::vector<SchedCmd> toOld;
    std::vector<SchedCmd> toNew;
    std::vector<SchedCmd> toOther;
    std::vector<SchedMsg> toClient;
    Dispatcher::Worker oldSession{.send = recordInto(toOld), .abort = {}, .id = {}};
    disp.workerMsgs(oldSession, helloFrom("w1:50051", 3));
    auto client = disp.connectClient(recordMsgsInto(toClient), {});
    disp.clientMsgs(client, wantOf(drvA));
    assert(expectsIn(toOld) == 1);
    // One free slot elsewhere, fewer than w1's: drvA must not land there.
    Dispatcher::Worker other{.send = recordInto(toOther), .abort = {}, .id = {}};
    disp.workerMsgs(other, helloFrom("w2:50051", 1));

    // w1 again, on a new session, still expecting drvA.
    auto reconnect = helloFrom("w1:50051", 3);
    auto * running = reconnect.mutable_msgs(0)->mutable_hello()->add_running();
    running->set_drv_path(drvA);
    running->set_assign_id(toOld.back().expect().assign_id());
    Dispatcher::Worker newSession{.send = recordInto(toNew), .abort = {}, .id = {}};
    disp.workerMsgs(newSession, reconnect);
    assert(connectedBuilders(disp) == 2);

    // Now the scheduler notices that the old session ended.
    disp.workerGone(oldSession);
    assert(connectedBuilders(disp) == 2);
    assert(expectsIn(toOther) == 0);
    // The client hears again where drvA runs (the Hello's reconciliation),
    // always the first placement.
    auto const placed = toOld.back().expect().assign_id();
    assert(std::ranges::all_of(toClient, [&](const SchedMsg & msg) -> bool {
        return !msg.has_assigned() || (msg.assigned().worker_addr() == "w1:50051" && msg.assigned().assign_id() == placed);
    }));
    // New work reaches w1, over the session it has now.
    auto const before = assigned(toClient);
    disp.clientMsgs(client, wantOf(drvB));
    assert(expectsIn(toNew) == 1);
    assert(assigned(toClient) == before + 1);

    // The current session's end still takes w1 away. Its builds are held for
    // its return (Core::holdMs); then one of them goes to w2's slot.
    disp.workerGone(newSession);
    assert(connectedBuilders(disp) == 1);
    assert(expectsIn(toOther) == 0);
    now = nixgrpc::sched::Core::holdMs;
    disp.tick();
    assert(expectsIn(toOther) == 1);

    disp.clientGone(client);
    disp.workerGone(other);
}

// A replaced session's Done can arrive while the new session is live: the
// worker built the drv and said so on the old connection, and its new Hello
// omitted it, so the drv was placed there again. The late Done does not end
// that new placement: another client wanting the drv is told where it runs
// and takes no new one. The new session's own Load and Done count.
void aReplacedSessionsLateDoneLeavesTheNewPlacement()
{
    Farm farm;
    Session old;
    farm.hello(old.conn, "w:1");
    farm.want("a.drv");
    Session fresh;
    farm.hello(fresh.conn, "w:1");
    assert(fresh.expected == std::vector<std::string>{"a.drv"});

    nix::remote::WorkerMsgs late;
    auto * done = late.add_msgs()->mutable_done();
    done->set_drv_path("a.drv");
    done->set_assign_id(old.lastAssignId);
    done->set_outcome(nix::remote::Done::BUILT);
    late.add_msgs()->mutable_load()->set_draining(true);
    bool refused = false;
    try {
        farm.disp.workerMsgs(old.conn, late);
    } catch (std::exception &) {
        refused = true;
    }
    assert(refused);

    std::vector<std::string> told;
    auto const client = [&farm, &told] -> Dispatcher::ClientPtr {
        return farm.disp.connectClient(
            [&told](const nix::remote::SchedMsg & msg) -> bool {
                if (msg.has_assigned()) {
                    told.push_back(msg.assigned().worker_addr());
                }
                return true;
            },
            {});
    };
    nix::remote::ClientMsgs want;
    auto * wnt = want.add_msgs()->mutable_want();
    wnt->set_drv_path("a.drv");
    wnt->set_system("x");
    auto second = client();
    farm.disp.clientMsgs(second, want);
    assert(told == std::vector<std::string>{"w:1"});
    assert(fresh.expected.size() == 1);
    assert(!farm.disp.membership()->at("x").front().draining);

    nix::remote::WorkerMsgs load;
    load.add_msgs()->mutable_load()->set_draining(true);
    farm.disp.workerMsgs(fresh.conn, load);
    assert(farm.disp.membership()->at("x").front().draining);
    load.mutable_msgs(0)->mutable_load()->set_draining(false);
    farm.disp.workerMsgs(fresh.conn, load);
    nix::remote::WorkerMsgs built;
    auto * own = built.add_msgs()->mutable_done();
    own->set_drv_path("a.drv");
    own->set_assign_id(fresh.lastAssignId);
    own->set_outcome(nix::remote::Done::BUILT);
    farm.disp.workerMsgs(fresh.conn, built);
    auto third = client();
    farm.disp.clientMsgs(third, want);
    assert(fresh.expected.size() == 2);

    farm.disp.clientGone(second);
    farm.disp.clientGone(third);
    farm.disp.workerGone(fresh.conn);
}

// A builder's first session can say Hello after its second one: behind a
// balancer, the first connection's bytes can be held up until the builder
// gave up on it and reconnected. The late Hello takes the worker and ends
// the live session (its abort), so the builder reconnects; that Hello, the
// newest, takes the worker back with the build it reports, and the dead
// sessions' ends take nothing away.
void testLateFirstHelloEndsInAReconnect()
{
    Farm farm;
    Session live;
    farm.hello(live.conn, "w:1");
    farm.want("a.drv");
    assert(live.expected == std::vector<std::string>{"a.drv"});

    // The first session's Hello, sent before, arrives now.
    Session dead;
    farm.hello(dead.conn, "w:1");
    assert(live.ended);

    // The builder reconnects, still expecting a.drv.
    nix::remote::WorkerMsgs reconnect;
    auto * hel = reconnect.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(2);
    auto * running = hel->add_running();
    running->set_drv_path("a.drv");
    running->set_assign_id(live.lastAssignId);
    Session next;
    farm.disp.workerMsgs(next.conn, reconnect);
    assert(dead.ended);
    farm.disp.workerGone(live.conn);
    farm.disp.workerGone(dead.conn);
    assert(farm.disp.membership()->at("x").size() == 1);
    farm.want("b.drv");
    assert(next.expected == std::vector<std::string>{"b.drv"});
    farm.disp.workerGone(next.conn);
}

// A worker in the scheduler's own process answers from inside the delivery
// of a command, here by giving an Expect back as a draining builder does.
void loopbackWorkerMayAnswerACommand()
{
    Farm farm;
    std::vector<std::string> expected;
    std::shared_ptr<Dispatcher::Worker> worker;
    worker = farm.disp.loopbackWorker([&](const nix::remote::SchedCmd & cmd) -> void {
        if (!cmd.has_expect()) {
            return;
        }
        expected.push_back(cmd.expect().drv_path());
        if (expected.size() == 1) {
            nix::remote::WorkerMsgs msgs;
            auto * done = msgs.add_msgs()->mutable_done();
            done->set_drv_path(cmd.expect().drv_path());
            done->set_assign_id(cmd.expect().assign_id());
            done->set_outcome(nix::remote::Done::GIVEN_BACK);
            farm.disp.workerMsgs(*worker, msgs);
        }
    });
    farm.hello(*worker, "w:1");
    farm.want("a.drv");
    // Given back once, then placed again on the only worker there is.
    assert((expected == std::vector<std::string>{"a.drv", "a.drv"}));
    farm.disp.workerGone(*worker);
}

// A worker that stops taking builds gives back what it was told to expect.
// That says nothing about the derivation, which may return there.
void aWorkerThatRestedGetsItsDerivationBack()
{
    Farm farm;
    Session rested;
    Session busy;
    farm.hello(rested.conn, "w:1", 1);
    farm.want("a.drv");
    farm.hello(busy.conn, "w:2", 1);
    farm.want("b.drv");
    assert(busy.expected == std::vector<std::string>{"b.drv"});

    nix::remote::WorkerMsgs msgs;
    msgs.add_msgs()->mutable_load()->set_draining(true);
    auto * done = msgs.add_msgs()->mutable_done();
    done->set_drv_path("a.drv");
    done->set_assign_id(rested.lastAssignId);
    done->set_outcome(nix::remote::Done::GIVEN_BACK);
    done->set_reason(nix::remote::Done::DRAINING);
    msgs.add_msgs()->mutable_load()->set_draining(false);
    farm.disp.workerMsgs(rested.conn, msgs);

    assert((rested.expected == std::vector<std::string>{"a.drv", "a.drv"}));
    farm.disp.workerGone(rested.conn);
    farm.disp.workerGone(busy.conn);
}

// A Load that states max_jobs changes the slots of a connected worker. The
// Loads of the test above state none and leave them.
void aLoadWithMaxJobsChangesTheSlots()
{
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1", 1);
    farm.want("a.drv");
    farm.want("b.drv");
    assert(worker.expected == std::vector<std::string>{"a.drv"});

    // As read from the wire: max_jobs is field 3.
    constexpr int maxJobsField = 3;
    nix::remote::Load sent;
    sent.mutable_unknown_fields()->AddVarint(maxJobsField, 2);
    nix::remote::WorkerMsgs grown;
    bool const parsed = grown.add_msgs()->mutable_load()->ParseFromString(sent.SerializeAsString());
    assert(parsed);
    farm.disp.workerMsgs(worker.conn, grown);
    assert((worker.expected == std::vector<std::string>{"a.drv", "b.drv"}));
    farm.disp.workerGone(worker.conn);
}

// Hello.machines reaches the scheduler with the features a machine offers.
// A Load with max_jobs replaces them with its own, an empty list too, and
// one without max_jobs leaves them.
void aWorkersMachinesReachTheScheduler()
{
    Farm farm;
    Session worker;
    nix::remote::WorkerMsgs msgs;
    auto * hel = msgs.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->add_features("kvm");
    hel->set_max_jobs(3);
    nix::remote::MachineFeatures offered;
    offered.add_features("kvm");
    auto * machine = hel->add_machines();
    machine->mutable_systems()->emplace("x", offered);
    machine->set_jobs(1);
    farm.disp.workerMsgs(worker.conn, msgs);
    // All need kvm: were the feature lost, no machine would build them and
    // the worker's own slots would take all three.
    for (auto const * drv : {"a.drv", "b.drv", "c.drv"}) {
        nix::remote::ClientMsgs wants;
        auto * wnt = wants.add_msgs()->mutable_want();
        wnt->set_drv_path(drv);
        wnt->set_system("x");
        wnt->add_required_features("kvm");
        farm.disp.clientMsgs(farm.client, wants);
    }
    assert(worker.expected == std::vector<std::string>{"a.drv"});

    nix::remote::WorkerMsgs drain;
    drain.add_msgs()->mutable_load();
    farm.disp.workerMsgs(worker.conn, drain);
    assert(worker.expected.size() == 1);

    // As read from the wire: max_jobs in field 3, and each machine one field 4
    // {1: map entry {1: system, 2: {1: feature}}, 2: jobs}.
    auto const varint = [](uint64_t value) -> std::string {
        constexpr uint64_t low = 0x7f;
        constexpr uint64_t more = 0x80;
        constexpr int bits = 7;
        std::string out;
        for (; value > low; value >>= bits) {
            out.push_back(static_cast<char>((value & low) | more));
        }
        out.push_back(static_cast<char>(value));
        return out;
    };
    constexpr int tagBits = 3;
    auto const number = [&](uint64_t field, uint64_t value) -> std::string { return varint(field << tagBits) + varint(value); };
    auto const bytes = [&](uint64_t field, const std::string & value) -> std::string {
        constexpr uint64_t lengthDelimited = 2;
        return varint(field << tagBits | lengthDelimited) + varint(value.size()) + value;
    };
    constexpr uint64_t maxJobsField = 3;
    constexpr uint64_t machineField = 4;
    std::string const entry = bytes(1, "x") + bytes(2, bytes(1, "kvm"));
    std::string const two = bytes(1, entry) + number(2, 2);
    nix::remote::WorkerMsgs some;
    bool const parsed =
        some.add_msgs()->mutable_load()->ParseFromString(number(maxJobsField, 3) + bytes(machineField, two));
    assert(parsed);
    farm.disp.workerMsgs(worker.conn, some);
    assert((worker.expected == std::vector<std::string>{"a.drv", "b.drv"}));

    nix::remote::WorkerMsgs none;
    none.add_msgs()->mutable_load()->set_max_jobs(3);
    farm.disp.workerMsgs(worker.conn, none);
    assert(worker.expected.size() == 3);
    farm.disp.workerGone(worker.conn);
}

// Load.max_jobs changes a builder's slots without a reconnect, as after
// SIGHUP (Coordinator::reloadNixConfig); a Load without it, as older builders
// send, leaves them. The builder starts with none: older builders say Hello
// with max_jobs 0 while they drain.
void loadRestoresSlotsAfterDrainingHello()
{
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1", 0);
    farm.want("a.drv");

    nix::remote::WorkerMsgs older;
    older.add_msgs()->mutable_load()->set_draining(false);
    farm.disp.workerMsgs(worker.conn, older);
    assert(farm.sentTo.empty());
    assert(farm.disp.membership()->at("x").front().draining);

    nix::remote::WorkerMsgs load;
    auto * recovered = load.add_msgs()->mutable_load();
    recovered->set_draining(false);
    recovered->set_max_jobs(2);
    farm.disp.workerMsgs(worker.conn, load);
    assert(farm.sentTo == std::vector<std::string>{"w:1"});
    assert(!farm.disp.membership()->at("x").front().draining);
    farm.disp.workerGone(worker.conn);
}

// A build that only machines taking no builds (away) can run waits for them,
// as their own queue would keep it: its client is not told that no worker
// can run it, which would fail the build after the client's grace.
void aBuildOnlyAwayMachinesRunWaits()
{
    Farm farm;
    Session worker;
    nix::remote::WorkerMsgs msgs;
    auto * hel = msgs.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(3);
    nix::remote::Machine away;
    away.mutable_systems()->emplace("x", nix::remote::MachineFeatures{});
    away.set_jobs(0);
    *hel->add_machines() = away;
    farm.disp.workerMsgs(worker.conn, msgs);
    farm.want("a.drv");
    assert(worker.expected.empty() && !farm.unplaceable);

    nix::remote::WorkerMsgs back;
    // Machines travel with max_jobs (Load.machines).
    auto * load = back.add_msgs()->mutable_load();
    load->set_max_jobs(3);
    auto * machine = load->add_machines();
    *machine = away;
    machine->set_jobs(1);
    farm.disp.workerMsgs(worker.conn, back);
    assert((worker.expected == std::vector<std::string>{"a.drv"}));
    farm.disp.workerGone(worker.conn);
}

// A Want of system "builtin" (builtin:fetchurl) counts as the default system
// once it reaches the scheduler; its nix-daemon runs it, on none of the
// machines, so machines full for the default system still let it be placed.
void aBuiltinTakesNoMachineSlot()
{
    Farm farm;
    Session worker;
    nix::remote::WorkerMsgs msgs;
    auto * hel = msgs.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(3);
    auto * machine = hel->add_machines();
    machine->mutable_systems()->emplace("x", nix::remote::MachineFeatures{});
    machine->set_jobs(1);
    farm.disp.workerMsgs(worker.conn, msgs);
    for (auto [drv, system] : {std::pair{"a.drv", "x"}, {"b.drv", "x"}, {"f.drv", "builtin"}}) {
        nix::remote::ClientMsgs wants;
        auto * wnt = wants.add_msgs()->mutable_want();
        wnt->set_drv_path(drv);
        wnt->set_system(system);
        farm.disp.clientMsgs(farm.client, wants);
    }
    assert((worker.expected == std::vector<std::string>{"a.drv", "f.drv"}));
    farm.disp.workerGone(worker.conn);
}

// A worker that gives back build after build for a failure of its own gets
// none for a while. Its client waits and is not told the build has no worker.
void aFailingWorkerIsRested()
{
    constexpr double rest = 30e3;
    Farm farm;
    Session sick;
    farm.hello(sick.conn, "w:1", 1);
    farm.want("a.drv");
    for (std::size_t round = 1; round <= 3; round++) {
        assert(sick.expected.size() == round);
        nix::remote::WorkerMsgs msgs;
        auto * done = msgs.add_msgs()->mutable_done();
        done->set_drv_path("a.drv");
        done->set_assign_id(sick.lastAssignId);
        done->set_outcome(nix::remote::Done::GIVEN_BACK);
        done->set_reason(nix::remote::Done::TRANSIENT_FAILURE);
        farm.disp.workerMsgs(sick.conn, msgs);
    }
    assert(sick.expected.size() == 3 && !farm.unplaceable);
    farm.nowMs = rest;
    farm.disp.tick();
    assert(sick.expected.size() == 4);
    farm.disp.workerGone(sick.conn);
}

// A builder whose last publish failed says so in its Hello and, when that
// changes, in a Load. Until one works again it gets a build only while no
// other worker has a slot, and the balancer gets it as draining.
void aBuilderThatCannotPublishIsKeptOutOfTheWay()
{
    Farm farm;
    Session broken;
    Session other;
    constexpr uint32_t more = 4; // so it would be picked first
    nixgrpc::Builder builder({.advertise = "w:1", .systems = {"x"}, .features = {}, .maxJobs = more}, farm.metrics);
    std::vector<bool> told;
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        for (const auto & msg : msgs.msgs()) {
            if (msg.has_load()) {
                told.push_back(msg.load().publish_failing());
            }
        }
        farm.disp.workerMsgs(broken.conn, msgs);
        return true;
    });
    auto const left = [&] -> bool { return farm.disp.membership()->at("x").front().draining; };

    builder.published(false);
    builder.greet();
    farm.hello(other.conn, "w:2");
    assert(told.empty() && left());
    farm.want("a.drv");
    // A Load for the drain says that publishing still fails.
    builder.setUnavailable(nixgrpc::Builder::Unavailable::lowDisk, true);
    builder.setUnavailable(nixgrpc::Builder::Unavailable::lowDisk, false);
    assert((told == std::vector<bool>{true, true}));
    farm.want("b.drv");
    farm.want("c.drv");
    assert((farm.sentTo == std::vector<std::string>{"w:2", "w:2", "w:1"})); // w:2 was full

    // One publish that works lifts it. Its Load says the drain again.
    builder.published(false);
    builder.setUnavailable(nixgrpc::Builder::Unavailable::lowDisk, true);
    builder.published(true);
    farm.want("d.drv");
    assert((told == std::vector<bool>{true, true, true, false}) && broken.expected == std::vector<std::string>{"c.drv"});
    builder.setUnavailable(nixgrpc::Builder::Unavailable::lowDisk, false);
    assert((broken.expected == std::vector<std::string>{"c.drv", "d.drv"}) && !left());
    builder.published(false);
    assert((told == std::vector<bool>{true, true, true, false, false, true}) && left());
    farm.disp.workerGone(broken.conn);
    farm.disp.workerGone(other.conn);
}

// A Load read from the wire: publish_failing is field 2, and a builder whose
// publishes work leaves it out. The scheduler takes both.
void aLoadSaysPublishFailingInFieldTwo()
{
    Farm farm;
    Session builder;
    farm.hello(builder.conn, "w:1");
    auto const left = [&] -> bool { return farm.disp.membership()->at("x").front().draining; };
    auto const load = [&](bool failing) -> void {
        constexpr int publishFailingField = 2;
        nix::remote::Load sent;
        if (failing) {
            sent.mutable_unknown_fields()->AddVarint(publishFailingField, 1);
        }
        nix::remote::WorkerMsgs msgs;
        bool const parsed = msgs.add_msgs()->mutable_load()->ParseFromString(sent.SerializeAsString());
        assert(parsed);
        farm.disp.workerMsgs(builder.conn, msgs);
    };
    load(true);
    assert(left());
    load(false);
    assert(!left());
    farm.disp.workerGone(builder.conn);
}

// A builder that greets while it drains says in that Load too that its
// publishes fail: the scheduler takes the state from every Load.
void aBuilderThatGreetsWhileDrainingSaysItCannotPublish()
{
    Farm farm;
    Session session;
    nixgrpc::Builder builder({.advertise = "w:1", .systems = {"x"}, .features = {}, .maxJobs = 1}, farm.metrics);
    std::vector<bool> told;
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        for (const auto & msg : msgs.msgs()) {
            if (msg.has_load()) {
                told.push_back(msg.load().publish_failing());
            }
        }
        farm.disp.workerMsgs(session.conn, msgs);
        return true;
    });
    builder.published(false);
    builder.setUnavailable(nixgrpc::Builder::Unavailable::lowDisk, true);
    builder.greet();
    assert((told == std::vector<bool>{true}));
    farm.disp.workerGone(session.conn);
}

// A builder whose publishes fail stays failing when it tells its capacity or
// its machines: the scheduler takes publish_failing from those Loads too.
void aCapacityLoadKeepsAFailingBuilderFailing()
{
    Farm farm;
    Session session;
    nixgrpc::Builder builder({.advertise = "w:1", .systems = {"x"}, .features = {}, .maxJobs = 1}, farm.metrics);
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        farm.disp.workerMsgs(session.conn, msgs);
        return true;
    });
    auto const left = [&] -> bool { return farm.disp.membership()->at("x").front().draining; };
    builder.published(false);
    builder.greet();
    assert(left());
    builder.setMaxJobs(2);
    assert(left());
    builder.setMachines({{.systems = {{"x", {}}}, .jobs = 1}});
    assert(left());
    farm.disp.workerGone(session.conn);
}

// One worker gives a build back while the other is busy. True if the build
// goes back to the giver.
auto backOnGiverWhileOtherBusy(nix::remote::Done::Reason reason) -> bool
{
    Farm farm;
    Session giver;
    Session busy;
    farm.hello(giver.conn, "w:1", 1);
    farm.want("a.drv");
    farm.hello(busy.conn, "w:2", 1);
    farm.want("b.drv");
    assert(busy.expected == std::vector<std::string>{"b.drv"});

    nix::remote::WorkerMsgs msgs;
    auto * done = msgs.add_msgs()->mutable_done();
    done->set_drv_path("a.drv");
    done->set_assign_id(giver.lastAssignId);
    done->set_outcome(nix::remote::Done::GIVEN_BACK);
    done->set_reason(reason);
    farm.disp.workerMsgs(giver.conn, msgs);

    bool const back = giver.expected == std::vector<std::string>{"a.drv", "a.drv"};
    assert(back || giver.expected == std::vector<std::string>{"a.drv"});
    farm.disp.workerGone(giver.conn);
    farm.disp.workerGone(busy.conn);
    return back;
}

// The hold of a build that only its worker's Hello names runs from the Hello.
void aBuildOnlyItsWorkerNamesIsRevokedAfterTheHold()
{
    constexpr double later = 5e3;
    Farm farm;
    Session lone;
    farm.nowMs = later;
    nix::remote::WorkerMsgs msgs;
    auto * hel = msgs.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(1);
    hel->add_running()->set_drv_path("a.drv");
    farm.disp.workerMsgs(lone.conn, msgs);
    farm.nowMs = later + nixgrpc::sched::Core::holdMs - 1;
    farm.disp.tick();
    assert(lone.revoked.empty());
    farm.nowMs = later + nixgrpc::sched::Core::holdMs;
    farm.disp.tick();
    assert(lone.revoked == std::vector<std::string>{"a.drv"});
    farm.disp.workerGone(lone.conn);
}

void aBuildGivenBackForAMissingInputDoesNotWaitForABusyWorker()
{
    assert(backOnGiverWhileOtherBusy(nix::remote::Done::INPUT_UNAVAILABLE));
}

void aBuildGivenBackForAFailureOfItsWorkerWaitsForTheOther()
{
    assert(!backOnGiverWhileOtherBusy(nix::remote::Done::TRANSIENT_FAILURE));
}

// The client names the refused assignment in both fields, so that a
// scheduler that reads either one reads it.
void aClientNamesTheRefusedAssignmentInBothFields()
{
    nix::remote::Want want;
    constexpr uint64_t assignId = 7;
    nixgrpc::setRefused(want, assignId);
    assert(want.refused() == assignId && want.bounced_assign_id() == assignId);
}

// A client that cannot reach the worker it was sent to is sent to another,
// also one that says so the older way.
void aClientThatCannotReachItsWorkerIsSentElsewhere(bool older)
{
    Farm farm;
    Session unreachable;
    Session other;
    constexpr uint32_t more = 4; // so it is picked first
    farm.hello(unreachable.conn, "w:1", more);
    farm.hello(other.conn, "w:2");
    farm.want("a.drv");
    assert(farm.sentTo == std::vector<std::string>{"w:1"});

    farm.want("a.drv", unreachable.lastAssignId, older);
    assert((farm.sentTo == std::vector<std::string>{"w:1", "w:2"}));
    assert(unreachable.revoked == std::vector<std::string>{"a.drv"});
    assert(other.expected == std::vector<std::string>{"a.drv"});
    farm.disp.workerGone(unreachable.conn);
    farm.disp.workerGone(other.conn);
}

// The only worker that offers a build runs it when its client names the
// assignment as one it could not use. The scheduler revokes the build there
// and places it there again, under a new id. The builder, wired to the
// dispatcher as coordinator.cc wires them, ends the revoked build with a
// Done that must name the placement the scheduler holds now: a Done for the
// first one ends nothing, and the slot stays taken once the client has left.
void aBounceOffTheOnlyWorkerLeavesNoSlotTaken()
{
    Farm farm;
    nixgrpc::Builder builder({.advertise = "w:1", .systems = {"x"}, .features = {}, .maxJobs = 1}, farm.metrics);
    uint64_t assignId = 0;
    auto const worker = farm.disp.loopbackWorker([&](const nix::remote::SchedCmd & cmd) -> void {
        if (cmd.has_expect()) {
            assignId = cmd.expect().assign_id();
            builder.onExpect(cmd.expect());
        } else if (cmd.has_revoke()) {
            builder.onRevoke(cmd.revoke());
        }
    });
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        farm.disp.workerMsgs(*worker, msgs);
        return true;
    });
    assert(builder.greet());
    farm.want("a.drv");
    auto const first = assignId;
    assert(builder.admit("a.drv").has_value()); // the client's build runs
    farm.want("a.drv", first);
    assert(assignId != first);
    builder.finished("a.drv", nix::remote::Done::CANCELLED, {}, "");
    nix::remote::ClientMsgs cancel;
    cancel.add_msgs()->mutable_cancel()->set_drv_path("a.drv");
    farm.disp.clientMsgs(farm.client, cancel);
    farm.want("b.drv");
    assert((farm.sentTo == std::vector<std::string>{"w:1", "w:1", "w:1"}));
    farm.disp.workerGone(*worker);
}

// The balancer asks for the builders of a system nobody builds for.
// Queries and uploads work on any builder, so it gets all of them, once each.
void aSystemWithoutBuildersGetsEveryBuilder()
{
    const Dispatcher::Membership members{
        {"arm", {{.addr = "a:1", .draining = false}, {.addr = "both:1", .draining = true}}},
        {"x86", {{.addr = "both:1", .draining = true}, {.addr = "b:1", .draining = false}}},
    };
    auto const own = Dispatcher::membersFor(members, "arm");
    assert(own.size() == 2 && own.at(0).addr == "a:1");
    auto const all = Dispatcher::membersFor(members, "riscv");
    assert(all.size() == 3);
    assert(all.at(0).addr == "a:1" && all.at(1).addr == "both:1" && all.at(2).addr == "b:1");
    assert(all.at(1).draining);
    assert(Dispatcher::membersFor({}, "riscv").empty());
}

// A builder behind a tunnel has no address the balancer could dial. Queries
// and uploads for its system go to the builders that have one.
void aSystemWithOnlyTunnelledBuildersGetsTheDialledOnes()
{
    Farm farm;
    Session dialled;
    Session tunnelled;
    farm.hello(dialled.conn, "10.0.0.1:50052");
    farm.hello(tunnelled.conn, "worker/arm-1", 2, "arm");
    auto const members = farm.disp.membership();
    auto const arm = Dispatcher::membersFor(*members, "arm");
    assert(arm.size() == 1 && arm.at(0).addr == "10.0.0.1:50052");
    farm.disp.workerGone(dialled.conn);
    farm.disp.workerGone(tunnelled.conn);
}

// The node's daemon starts while its nix-daemon hangs: the builder greets
// draining (Coordinator::start after askLocalDaemon), and builds are wanted.
// The scheduler in the same process must place none on it. Each would come
// straight back and be placed there again, inside greet(), which the
// daemon's readiness waits for. Past `cut` Expects that loop is cut here, so
// that it fails the count instead of hanging.
void aBuilderThatGreetsDrainingIsPlacedNothing()
{
    constexpr std::size_t cut = 100;
    Farm farm;
    nixgrpc::Builder builder({.advertise = "w:1", .systems = {"x"}, .features = {}, .maxJobs = 2}, farm.metrics);
    std::size_t expects = 0;
    auto const worker = farm.disp.loopbackWorker([&](const nix::remote::SchedCmd & cmd) -> void {
        if (cmd.has_expect() && ++expects <= cut) {
            builder.onExpect(cmd.expect());
        }
    });
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        farm.disp.workerMsgs(*worker, msgs);
        return true;
    });
    farm.want("a.drv");
    builder.setUnavailable(nixgrpc::Builder::Unavailable::localDaemonDown, true);
    assert(builder.greet());
    assert(expects == 0 && farm.sentTo.empty());
    // Its nix-daemon answers again: the build goes there.
    builder.setUnavailable(nixgrpc::Builder::Unavailable::localDaemonDown, false);
    assert(expects == 1 && farm.sentTo == std::vector<std::string>{"w:1"});
    farm.disp.workerGone(*worker);
}

// The hold of a build whose client left ends in a revoke. Once the scheduler
// has told its clients to go to its successor, the revoke ends the build
// only once no call waits for it: a client that follows its build still waits
// on the call it made here.
void aSchedulerThatHandedOverRevokesOnceUncalled()
{
    for (bool const handedOver : {false, true}) {
        Farm farm;
        Session only;
        farm.hello(only.conn, "w:1");
        farm.want("a.drv");
        assert(only.expected == std::vector<std::string>{"a.drv"});
        if (handedOver) {
            farm.disp.restarting();
        }
        farm.disp.clientGone(farm.client);
        farm.nowMs = nixgrpc::sched::Core::holdMs;
        farm.disp.tick();
        assert(only.revoked == std::vector<std::string>{"a.drv"});
        assert(only.onceUncalled == std::vector<bool>{handedOver});
        farm.disp.workerGone(only.conn);
    }
}

constexpr double holdMs = nixgrpc::sched::Core::holdMs;
// As long as an assignment is held for a client whose stream broke.
constexpr auto askedS = static_cast<uint32_t>(holdMs / 1000);

// A client asks to have its assigned build kept and leaves. The series say
// so until a client is back for the build, and again once that one left.
// The build is revoked when its hold ends, once, as without the asking, and
// the round that ends the keeping exports the series.
void aKeptAssignedBuildIsCountedAndRevokedOnce()
{
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1");
    farm.wantKeptAndLeave("a.drv", askedS);
    constexpr double backMs = 2000; // a client is back for the build
    constexpr double leftMs = 4000; // and has left again
    farm.nowMs = backMs;
    farm.disp.tick();
    assert(farm.series("lingering") == 1 && farm.series("running") == 1);
    farm.want("a.drv");
    farm.nowMs = leftMs;
    farm.disp.tick();
    assert(farm.sentTo.size() == 1 && farm.series("lingering") == 0);
    farm.disp.clientGone(farm.client);
    farm.nowMs = leftMs + holdMs - 1;
    farm.disp.tick();
    assert(worker.revoked.empty() && farm.series("lingering") == 1);
    farm.nowMs = leftMs + holdMs;
    farm.disp.tick();
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    assert(farm.series("lingering") == 0);
    farm.disp.workerGone(worker.conn);
}

// A build kept while it waits for a worker is forgotten when its time is
// over, and the round that forgets it exports the series, with nothing
// else going on.
void aKeptWaitingBuildsEndIsExported()
{
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1", 1);
    farm.want("busy.drv");
    farm.wantKeptAndLeave("q.drv", askedS);
    farm.disp.tick();
    assert(farm.series("lingering") == 1 && farm.series("queued") == 0);
    farm.nowMs = holdMs;
    farm.disp.tick();
    assert(farm.series("lingering") == 0);
    farm.disp.workerGone(worker.conn);
}

// A chain's build kept in the scheduler's own queue (the one slot busy) is
// forgotten once its lease is over, and the round that forgets it (the stats
// thread's, here the test's tick) exports that as it happens: `lingering`
// drops to 0 with nothing else going on.
void testKeptQueuedExpiryExported()
{
    constexpr uint32_t lingerS = 600;
    constexpr double capMs = 3000;
    Metrics metrics{""};
    // The test's clock, and its rounds (tick): the lease is over only once
    // the test says so.
    std::atomic<double> nowMs{0};
    Dispatcher disp(
        Dispatcher::Config{
            .defaultSystem = "x86_64-linux",
            .present = {},
            .lookupThreads = 0,
            .nowMs = [&nowMs] -> double { return nowMs; },
            .maxLingerMs = capMs},
        metrics);
    Dispatcher::Worker worker{.send = [](const SchedCmd &) -> bool { return true; }, .abort = {}, .id = {}};
    WorkerMsgs hello;
    auto * hel = hello.add_msgs()->mutable_hello();
    hel->set_addr("w0:50051");
    hel->add_systems("x86_64-linux");
    hel->add_features("kvm");
    hel->set_max_jobs(1);
    disp.workerMsgs(worker, hello);
    auto const series = [&metrics](const char * kind) -> std::optional<double> {
        return metrics.schedSystemNow("x86_64-linux", "kvm", kind);
    };
    auto const follow = [&disp](const char * drv, uint32_t linger, const char * lease) -> Dispatcher::ClientPtr {
        auto client = disp.connectClient([](const SchedMsg &) -> bool { return true; }, {});
        ClientMsgs want;
        auto * wnt = want.add_msgs()->mutable_want();
        wnt->set_drv_path(drv);
        wnt->add_required_features("kvm");
        wnt->set_linger_s(linger);
        wnt->set_lease_id(lease);
        disp.clientMsgs(client, want);
        return client;
    };
    auto const busy = follow("/nix/store/00000000000000000000000000000000-busy.drv", 0, "");
    auto const chain = follow("/nix/store/11111111111111111111111111111111-chain.drv", lingerS, "chain-1");
    disp.clientGone(chain);
    // Exported within a round (a tick), the cap not yet over.
    disp.tick();
    assert(series("lingering") == 1.0 && series("queued") == 0.0 && series("running") == 1.0);
    // The round in which the cap is over exports it, with nothing else going on.
    nowMs = capMs + 1;
    disp.tick();
    assert(series("lingering") == 0.0 && series("queued") == 0.0);
    disp.clientGone(busy);
    disp.workerGone(worker);
}

// A client is told its build is unplaceable and leaves, and the build is
// kept. A worker that can run it comes and is busy, a client is back for
// the build, and the worker goes: that client is told Unplaceable, as it
// is for a build that was not kept.
void aClientBackForAKeptBuildIsToldUnplaceable()
{
    Farm farm;
    farm.wantKeptAndLeave("u.drv", askedS);
    Session worker;
    farm.hello(worker.conn, "w:1", 1);
    farm.want("busy.drv");
    farm.want("u.drv");
    assert(farm.sentTo.size() == 1 && !farm.unplaceable);
    farm.disp.workerGone(worker.conn);
    assert(farm.unplaceable);
}

// The same build, kept, is reported as running by a worker's Hello, and a
// client wants it only after the kept time: it is sent to that worker.
// The worker goes and does not return within its hold: that client is
// told Unplaceable too.
void aClientAfterTheKeptTimeIsToldUnplaceable()
{
    constexpr uint64_t reported = 7; // the worker's id for its assignment
    Farm farm;
    farm.wantKeptAndLeave("v.drv", askedS);
    Session worker;
    nix::remote::WorkerMsgs msgs;
    auto * hel = msgs.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(1);
    auto * run = hel->add_running();
    run->set_drv_path("v.drv");
    run->set_assign_id(reported);
    farm.disp.workerMsgs(worker.conn, msgs);
    farm.nowMs = holdMs;
    farm.disp.tick();
    farm.want("v.drv");
    assert(farm.sentTo.size() == 1 && !farm.unplaceable);
    farm.disp.workerGone(worker.conn);
    farm.nowMs = 3 * holdMs;
    farm.disp.tick();
    assert(farm.unplaceable);
}

// A message whose answer cannot be sent fails, and on a lookup thread that
// refuses its client, with the reason. The refusal is final: the failed
// message is not applied again, and what the client sends after it is dropped.
void aMessageThatFailsRefusesItsClient()
{
    constexpr size_t tooLong = 65; // a system this long is answered Unplaceable
    nixgrpc::Metrics metrics{""};
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x",
            .present = [](const std::vector<std::string> & /*keys*/) -> std::unordered_set<std::string> { return {}; },
            .lookupThreads = 1,
            .nowMs = [] -> double { return 0; }},
        metrics};
    int answers = 0;
    std::promise<std::string> refused;
    auto const client = disp.connectClient(
        [&](const nix::remote::SchedMsg & msg) -> bool {
            answers += msg.has_unplaceable() ? 1 : 0;
            if (answers == 1) {
                throw std::runtime_error("the stream is gone");
            }
            return true;
        },
        [&](std::string_view why) -> void { refused.set_value(std::string(why)); });
    auto const sends = [&](bool lookedUp) -> bool {
        nix::remote::ClientMsgs msgs;
        auto * want = msgs.add_msgs()->mutable_want();
        want->set_drv_path("a.drv");
        want->set_system(std::string(tooLong, 'x'));
        if (lookedUp) {
            want->add_out_keys("a.drv");
        }
        try {
            disp.clientMsgs(client, msgs);
        } catch (std::runtime_error &) {
            return false;
        }
        return true;
    };
    assert(sends(true)); // fails on the lookup thread
    auto reason = refused.get_future();
    assert(reason.wait_for(std::chrono::minutes(1)) == std::future_status::ready);
    assert(reason.get() == "the stream is gone");
    assert(sends(false));
    assert(answers == 1);
    disp.clientGone(client);
}

// Every upload of a.drv's inputs to its worker fails (uploadBounce), and
// another client's follow keeps the placement there. The scheduler sends the
// job back to it each time, and it gives up after its retries all the same.
void uploadsThatFailGiveUpWhileAnotherFollows()
{
    using nixgrpc::exec::Executor;
    constexpr int most = 10; // ends a loop that would not end
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1");
    farm.want("a.drv");
    Executor exe({.threads = 1, .rescheduleRetries = 2, .keepGoing = true});
    auto const job = exe.add(0, {});
    auto const link = farm.disp.connectClient(
        [&](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_assigned()) {
                exe.onAssigned(
                    job,
                    {.addr = msg.assigned().worker_addr(), .assignId = msg.assigned().assign_id(), .system = {}});
            }
            return true;
        },
        {});
    exe.connected();
    auto now = nixgrpc::exec::Clock::now();
    int uploads = 0;
    while (exe.remainingJobs() > 0 && uploads < most) {
        for (auto part = exe.takeBatch(); !part.cancels.empty() || !part.wants.empty(); part = exe.takeBatch()) {
            nix::remote::ClientMsgs msgs;
            if (part.cancels.empty()) {
                msgs.add_msgs()->mutable_want()->set_drv_path("a.drv");
                msgs.mutable_msgs(0)->mutable_want()->set_system("x");
            } else {
                msgs.add_msgs()->mutable_cancel()->set_drv_path("a.drv");
            }
            farm.disp.clientMsgs(link, msgs);
        }
        assert(exe.next());
        uploads++;
        exe.bounced(job, now, {});
        now += std::chrono::hours(1);
        exe.reap(now, std::chrono::hours(2));
    }
    assert(uploads == 3);
    assert(worker.expected.size() == 1); // one placement throughout
    farm.disp.clientGone(link);
    farm.disp.clientGone(farm.client);
    farm.disp.workerGone(worker.conn);
}

// A Cancel or a Release applied between a refusal and the stream's end
// counts: held for a client's return, or kept for its lease, the build
// would keep its slot for nobody. A Want does not.
void aCancelAfterARefusalCounts()
{
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1", 3); // one slot stays free
    farm.wantKeptAndLeave("r.drv", askedS, "chain-1");
    farm.want("a.drv");
    assert(worker.expected.size() == 2);
    farm.client->gone = true; // as the lookup thread that refuses it
    farm.want("b.drv");
    assert(worker.expected.size() == 2);
    nix::remote::ClientMsgs msgs;
    msgs.add_msgs()->mutable_cancel()->set_drv_path("a.drv");
    msgs.add_msgs()->mutable_release()->set_lease_id("chain-1");
    farm.disp.clientMsgs(farm.client, msgs);
    assert((worker.revoked == std::vector<std::string>{"a.drv", "r.drv"}));
    farm.disp.clientGone(farm.client);
    farm.disp.workerGone(worker.conn);
}

// A scheduler with a cache to ask looks the Wants of a stream message up on
// side threads, and the lookups return in any order. One client's messages
// are applied in the order they came all the same. A Want does not pass an
// earlier one. A Cancel, which needs no lookup, waits for the earlier Want of
// its job: applied first it would cancel nothing, and the job would then be
// placed for a client that no longer follows it.
void aClientsMessagesAreAppliedInTheirOrder()
{
    constexpr std::chrono::minutes bound{1}; // no wait below is without end
    constexpr uint32_t slots = 4;
    nixgrpc::Metrics metrics{""};
    std::mutex mtx;
    std::condition_variable cond;
    std::vector<std::string> asked; // of the cache; under mtx, as the next two
    bool answer = false;            // the cache may answer for first.drv
    std::vector<std::string> told;  // what the worker was told
    auto const has = [](const std::vector<std::string> & list, const std::string & item) -> bool {
        return std::ranges::find(list, item) != list.end();
    };
    auto const seen = [&](const std::vector<std::string> & list, const std::string & item) -> bool {
        std::unique_lock lock(mtx);
        return cond.wait_for(lock, bound, [&] -> bool { return has(list, item); });
    };
    Dispatcher::Worker worker{
        .send = [&](const nix::remote::SchedCmd & cmd) -> bool {
            const std::scoped_lock lock(mtx);
            if (cmd.has_expect()) {
                told.push_back("expect " + cmd.expect().drv_path());
            }
            if (cmd.has_revoke()) {
                told.push_back("revoke " + cmd.revoke().drv_path());
            }
            cond.notify_all();
            return true;
        },
        .abort = [] -> void {},
        .id = {}};
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x",
            .present = [&](const std::vector<std::string> & keys) -> std::unordered_set<std::string> {
                std::unique_lock lock(mtx);
                asked.insert(asked.end(), keys.begin(), keys.end());
                cond.notify_all();
                if (has(keys, "first.drv")) {
                    cond.wait_for(lock, bound, [&] -> bool { return answer; });
                }
                return {};
            },
            .lookupThreads = 2,
            .nowMs = [] -> double { return 0; }},
        metrics};
    {
        nix::remote::WorkerMsgs msgs;
        auto * hel = msgs.add_msgs()->mutable_hello();
        hel->set_addr("w:1");
        hel->add_systems("x");
        hel->set_max_jobs(slots);
        disp.workerMsgs(worker, msgs);
    }
    auto const quiet = [](const nix::remote::SchedMsg & /*msg*/) -> bool { return true; };
    auto const client = disp.connectClient(quiet, {});
    auto const other = disp.connectClient(quiet, {});
    // The cache key of a Want is its name.
    auto const wants = [&](const Dispatcher::ClientPtr & from, const std::string & drv) -> void {
        nix::remote::ClientMsgs msgs;
        auto * want = msgs.add_msgs()->mutable_want();
        want->set_drv_path(drv);
        want->set_system("x");
        want->add_out_keys(drv);
        disp.clientMsgs(from, msgs);
    };

    wants(client, "first.drv"); // its lookup waits for `answer`
    assert(seen(asked, "first.drv"));
    wants(client, "second.drv"); // its lookup returns at once
    // The one free lookup thread comes to this when it is done with second.drv.
    wants(other, "marker.drv");
    assert(seen(asked, "marker.drv"));
    {
        nix::remote::ClientMsgs msgs; // needs no lookup
        msgs.add_msgs()->mutable_cancel()->set_drv_path("first.drv");
        disp.clientMsgs(client, msgs);
    }
    {
        const std::scoped_lock lock(mtx);
        assert(!has(told, "expect second.drv"));
        answer = true;
    }
    cond.notify_all();
    wants(client, "last.drv");
    assert(seen(told, "expect last.drv"));
    {
        const std::scoped_lock lock(mtx);
        std::erase(told, "expect marker.drv");
        assert((told == std::vector<std::string>{"expect first.drv", "expect second.drv", "revoke first.drv", "expect last.drv"}));
    }
    disp.clientGone(client);
    disp.clientGone(other);
    disp.workerGone(worker);
}

// The client's executor and a scheduler that does not keep one client's
// messages in order, joined as the client joins them. Such a scheduler
// applies a stream message without a Want before it reads the next one, but
// two messages with Wants in either order: here the test applies the later
// first. A job that bounced while a more urgent one took its thread is
// cancelled and wanted again in the next message; that Want must not be
// applied before the Cancel, or the job is left wanted without an entry.
void aCancelIsNotPassedByALaterWant()
{
    using nixgrpc::exec::Executor;
    using nixgrpc::exec::JobId;
    Farm farm;
    std::map<std::string, uint64_t> ids; // the assignment of each Expect
    Dispatcher::Worker only{
        .send = [&](const nix::remote::SchedCmd & cmd) -> bool {
            if (cmd.has_expect()) {
                ids[cmd.expect().drv_path()] = cmd.expect().assign_id();
            }
            return true;
        },
        .abort = [] -> void {},
        .id = {}};
    farm.hello(only, "w:1");

    Executor exe({.threads = 2, .rescheduleRetries = Executor::defaultRescheduleRetries, .keepGoing = true});
    const std::vector<std::string> names{"other.drv", "slow.drv", "urgent.drv"};
    auto const other = exe.add(5, {});
    auto const slow = exe.add(1, {});
    std::vector<nix::remote::Assigned> inbox;
    auto const client = farm.disp.connectClient(
        [&](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_assigned()) {
                inbox.push_back(msg.assigned());
            }
            return true;
        },
        {});
    auto const answers = [&] -> void {
        for (auto const & asg : std::exchange(inbox, {})) {
            for (JobId jid = 0; jid < names.size(); jid++) {
                if (names.at(jid) == asg.drv_path()) {
                    exe.onAssigned(jid, {.addr = asg.worker_addr(), .assignId = asg.assign_id(), .system = {}});
                }
            }
        }
    };
    auto const apply = [&](const nix::remote::ClientMsgs & msgs) -> void {
        farm.disp.clientMsgs(client, msgs);
        answers();
    };
    // One stream message per batch; those with Wants wait in `late`. As the
    // client, a flush takes two batches (Cancels, then Wants); none is left.
    std::vector<nix::remote::ClientMsgs> late;
    auto const flush = [&] -> void {
        for (int call = 0; call < 2; call++) {
            auto const part = exe.takeBatch();
            nix::remote::ClientMsgs msgs;
            for (auto const jid : part.cancels) {
                msgs.add_msgs()->mutable_cancel()->set_drv_path(names.at(jid));
            }
            for (auto const jid : part.wants) {
                auto * want = msgs.add_msgs()->mutable_want();
                want->set_drv_path(names.at(jid));
                want->set_system("x");
            }
            if (part.wants.empty()) {
                apply(msgs);
            } else {
                late.push_back(msgs);
            }
        }
        auto const rest = exe.takeBatch();
        assert(rest.wants.empty() && rest.cancels.empty());
    };
    auto const applyLate = [&] -> void {
        for (auto const & msgs : std::views::reverse(late)) {
            apply(msgs);
        }
        late.clear();
    };
    auto const ends = [&](const std::string & drv, nix::remote::Done::Outcome outcome) -> void {
        nix::remote::WorkerMsgs msgs;
        auto * done = msgs.add_msgs()->mutable_done();
        done->set_drv_path(drv);
        done->set_assign_id(ids.at(drv));
        done->set_outcome(outcome);
        farm.disp.workerMsgs(only, msgs);
        answers();
    };

    exe.connected();
    flush();
    applyLate(); // other and slow are placed
    assert(exe.next() && exe.next());
    farm.want("q1.drv"); // another client's builds wait for a slot
    farm.want("q2.drv");
    exe.add(3, {}); // urgent
    // slow's stream breaks: the worker ends the build, the slot goes on.
    ends("slow.drv", nix::remote::Done::CANCELLED);
    exe.bounced(slow, nixgrpc::exec::Clock::now());
    flush(); // the urgent job takes the free thread
    ends("other.drv", nix::remote::Done::BUILT);
    exe.finished(other, true);
    flush(); // a thread is free for slow again
    applyLate();
    ends("q1.drv", nix::remote::Done::BUILT);
    ends("q2.drv", nix::remote::Done::BUILT);
    for (int round = 0; round < 4; round++) {
        auto const work = exe.next();
        if (!work) {
            break;
        }
        ends(names.at(work->first), nix::remote::Done::BUILT);
        exe.finished(work->first, true);
        flush();
        applyLate();
    }
    const auto * done = std::get_if<nixgrpc::exec::state::Done>(&exe.at(slow));
    assert(done != nullptr && done->succeeded);
    farm.disp.clientGone(client);
    farm.disp.workerGone(only);
}

// A single node taken over, seen from the new process: its scheduler took
// over from the one that placed a.drv on the node, n:1, where the old
// process still builds it for the client. The new process's builder has
// one slot, and the client wants b.drv too.
struct Successor
{
    using Executor = nixgrpc::exec::Executor;

    bool says; // the client fills in Want.running_on; one from before the field does not
    Executor exe{Executor::Config{
        .threads = 2, .rescheduleRetries = Executor::defaultRescheduleRetries, .keepGoing = true}};
    nixgrpc::exec::JobId jobA = exe.add(2, {});
    nixgrpc::exec::JobId jobB = exe.add(1, {});
    nixgrpc::Metrics metrics{""};
    double nowMs = 0;
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x", .present = {}, .lookupThreads = 0, .nowMs = [this] -> double { return nowMs; }},
        metrics};
    nixgrpc::Clock::time_point clock = nixgrpc::Clock::now(); // the builder's
    nixgrpc::Builder node{
        {.advertise = "n:1",
         .systems = {"x"},
         .features = {},
         .maxJobs = 1,
         .now = [this] -> nixgrpc::Clock::time_point { return clock; }},
        metrics};
    std::vector<std::string> expected; // what the new process's builder was told to expect
    std::shared_ptr<Dispatcher::Worker> session = disp.loopbackWorker([this](const nix::remote::SchedCmd & cmd) -> void {
        if (cmd.has_expect()) {
            expected.push_back(cmd.expect().drv_path());
            node.onExpect(cmd.expect());
        } else if (cmd.has_revoke()) {
            node.onRevoke(cmd.revoke());
        }
    });
    Dispatcher::ClientPtr client;

    explicit Successor(bool saysWhere)
        : says(saysWhere)
    {
        exe.connected();
        exe.takeWants();
        // The old scheduler placed a.drv on n:1 and the client called it there.
        constexpr uint64_t placedByTheOldOne = 7;
        exe.onAssigned(jobA, {.addr = "n:1", .assignId = placedByTheOldOne, .system = {}});
        exe.next();
        // Its restarting() ended the stream. The client comes to the new one.
        exe.disconnected();
        node.setSend([this](const nix::remote::WorkerMsgs & msgs) -> bool {
            disp.workerMsgs(*session, msgs);
            return true;
        });
        node.greet();
        client = disp.connectClient(
            [this](const nix::remote::SchedMsg & msg) -> bool {
                if (msg.has_assigned()) {
                    exe.onAssigned(
                        msg.assigned().drv_path() == "a.drv" ? jobA : jobB,
                        {.addr = msg.assigned().worker_addr(), .assignId = msg.assigned().assign_id(), .system = {}});
                }
                return true;
            },
            {});
        exe.connected();
    }

    Successor(const Successor &) = delete;
    Successor(Successor &&) = delete;
    auto operator=(const Successor &) -> Successor & = delete;
    auto operator=(Successor &&) -> Successor & = delete;

    ~Successor()
    {
        disp.clientGone(other);
        disp.clientGone(client);
        disp.workerGone(*session);
        node.setSend(nullptr);
    }

    // What the client has to send, as GrpcStore sends it: Cancels, then Wants.
    void flush()
    {
        nix::remote::ClientMsgs msgs;
        for (auto const jid : exe.takeCancels()) {
            msgs.add_msgs()->mutable_cancel()->set_drv_path(jid == jobA ? "a.drv" : "b.drv");
        }
        for (auto const jid : exe.takeWants()) {
            auto * want = msgs.add_msgs()->mutable_want();
            want->set_drv_path(jid == jobA ? "a.drv" : "b.drv");
            want->set_system("x");
            want->set_refused(exe.refused(jid));
            if (says) {
                want->set_running_on(exe.runningOn(jid));
            }
        }
        if (msgs.msgs_size() > 0) {
            disp.clientMsgs(client, msgs);
        }
    }

    // The new process's builder ends its build of `drv`.
    void built(const std::string & drv)
    {
        node.finished(drv, nix::remote::Done::BUILT, {}, {});
    }

    // Another client of the new scheduler, and the drvs it was sent to. It
    // Wants `drv`, saying where its build of it runs if it runs one, or
    // Cancels it.
    std::vector<std::string> told;
    Dispatcher::ClientPtr other = disp.connectClient(
        [this](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_assigned()) {
                told.push_back(msg.assigned().drv_path());
            }
            return true;
        },
        {});

    void otherWants(const std::string & drv, bool runsItAtTheOldProcess = false)
    {
        nix::remote::ClientMsgs msgs;
        auto * want = msgs.add_msgs()->mutable_want();
        want->set_drv_path(drv);
        want->set_system("x");
        want->set_running_on(runsItAtTheOldProcess ? "n:1" : "");
        disp.clientMsgs(other, msgs);
    }

    void otherCancels(const std::string & drv)
    {
        nix::remote::ClientMsgs msgs;
        msgs.add_msgs()->mutable_cancel()->set_drv_path(drv);
        disp.clientMsgs(other, msgs);
    }
};

// The client Wants a.drv again (Executor::connected) and leaves alone an
// Assigned to the address it builds on already (Executor::onAssigned), so
// nobody would claim a placement of it here. For a client that says where
// its build runs none is made: the node's slot goes to b.drv. One that
// does not say is placed as before, and its Cancel, once its build is over,
// ends that placement.
void aBuildInFlightOnThePredecessorTakesNoSlotHere()
{
    for (bool const says : {false, true}) {
        Successor suc(says);
        suc.flush();
        assert(std::holds_alternative<nixgrpc::exec::state::Running>(suc.exe.at(suc.jobA)));
        assert(suc.expected == std::vector<std::string>{says ? "b.drv" : "a.drv"});
        suc.exe.finished(suc.jobA, true);
        suc.flush();
        assert(suc.expected.back() == "b.drv" && suc.node.holding() == 1);
    }
}

// The old process loses its build of a.drv: the client's call bounces and
// it Wants a.drv again, now running nowhere. It is placed here once the
// slot is free.
void aBuildLostWithThePredecessorIsPlacedHere()
{
    Successor suc(true);
    suc.flush();
    suc.exe.bounced(suc.jobA, nixgrpc::exec::Clock::now());
    suc.flush();
    assert(suc.expected == std::vector<std::string>{"b.drv"});
    suc.built("b.drv");
    assert((suc.expected == std::vector<std::string>{"b.drv", "a.drv"}));
}

// What one client says holds for it alone. Another client's Want for
// a.drv, queued before the first one said that its build of it runs at the
// old process, keeps its turn: it is placed before b.drv, which came later.
void aBuildInFlightIsPlacedForAnotherClientInItsTurn()
{
    Successor suc(true);
    suc.otherWants("c.drv"); // takes the slot
    suc.otherWants("a.drv"); // queued behind it
    suc.nowMs = 1;           // b.drv is queued later than a.drv was
    suc.flush();
    suc.built("c.drv");
    assert((suc.expected == std::vector<std::string>{"c.drv", "a.drv"}));
    assert((suc.told == std::vector<std::string>{"c.drv", "a.drv"}));
}

// With only clients that run it elsewhere left, a.drv leaves the queue:
// the other client gave it up, and the freed slot stays free. When that
// client Wants it again it is placed at once, and stays placed for it when
// the first client's build is over.
void aBuildInFlightIsPlacedOnlyWhileAnotherClientWantsIt()
{
    Successor suc(true);
    suc.flush();
    suc.otherWants("a.drv");
    suc.otherCancels("a.drv");
    suc.built("b.drv");
    assert(suc.expected == std::vector<std::string>{"b.drv"});
    suc.otherWants("a.drv");
    assert((suc.expected == std::vector<std::string>{"b.drv", "a.drv"}));
    suc.exe.finished(suc.jobA, true);
    suc.flush();
    assert(suc.node.holding() == 1);
}

// Two clients that each run at the old process what the other waits for
// hold nothing back from each other: both drvs are placed here in turn.
void twoClientsThatRunWhatTheOtherWaitsForAreBothServed()
{
    Successor suc(true);
    suc.otherWants("b.drv", true);
    suc.flush();
    suc.otherWants("a.drv");
    assert(suc.expected == std::vector<std::string>{"b.drv"});
    suc.built("b.drv");
    assert((suc.expected == std::vector<std::string>{"b.drv", "a.drv"}));
}

// A Want that meets a placed drv ends what its client said before: the
// other client's Want places a.drv here, the old process loses the first
// client's build and that client Wants a.drv again, now running nowhere.
// The other client gives a.drv up and the node, draining, gives back the
// placement nobody called. When it takes builds again a.drv is placed.
void aWantForAPlacedBuildEndsWhatItsClientSaidBefore()
{
    Successor suc(true);
    suc.flush();
    suc.built("b.drv");
    suc.otherWants("a.drv"); // placed here for the other client
    suc.exe.bounced(suc.jobA, nixgrpc::exec::Clock::now());
    suc.flush(); // the first client's Want meets the placed drv
    suc.otherCancels("a.drv");
    suc.node.setUnavailable(nixgrpc::Builder::Unavailable::stopping, true);
    suc.node.setUnavailable(nixgrpc::Builder::Unavailable::stopping, false);
    assert((suc.expected == std::vector<std::string>{"b.drv", "a.drv", "a.drv"}));
}

// A client that leaves sends its Cancels and ends its stream. A Cancel that
// still waits behind the lookup of an earlier message when the stream ends
// revokes its build then, not when the hold of a client that left ends.
void aCancelBehindALookupCountsWhenTheStreamEnds()
{
    constexpr std::chrono::minutes bound{1}; // no wait below is without end
    nixgrpc::Metrics metrics{""};
    std::mutex mtx;
    std::condition_variable cond;
    std::vector<std::string> asked; // of the cache; under mtx, as the next two
    bool answer = false;            // the cache may answer for gate.drv
    std::vector<std::string> told;  // what the worker was told
    auto const has = [](const std::vector<std::string> & list, const std::string & item) -> bool {
        return std::ranges::find(list, item) != list.end();
    };
    auto const seen = [&](const std::vector<std::string> & list, const std::string & item) -> bool {
        std::unique_lock lock(mtx);
        return cond.wait_for(lock, bound, [&] -> bool { return has(list, item); });
    };
    auto const revoked = [&] -> bool {
        const std::scoped_lock lock(mtx);
        return has(told, "revoke run.drv");
    };
    Dispatcher::Worker worker{
        .send = [&](const nix::remote::SchedCmd & cmd) -> bool {
            const std::scoped_lock lock(mtx);
            if (cmd.has_expect()) {
                told.push_back("expect " + cmd.expect().drv_path());
            }
            if (cmd.has_revoke()) {
                told.push_back("revoke " + cmd.revoke().drv_path());
            }
            cond.notify_all();
            return true;
        },
        .abort = [] -> void {},
        .id = {}};
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x",
            .present = [&](const std::vector<std::string> & keys) -> std::unordered_set<std::string> {
                std::unique_lock lock(mtx);
                asked.insert(asked.end(), keys.begin(), keys.end());
                cond.notify_all();
                if (has(keys, "gate.drv")) {
                    cond.wait_for(lock, bound, [&] -> bool { return answer; });
                }
                return {};
            },
            .lookupThreads = 1,
            .nowMs = [] -> double { return 0; }},
        metrics};
    {
        nix::remote::WorkerMsgs msgs;
        auto * hel = msgs.add_msgs()->mutable_hello();
        hel->set_addr("w:1");
        hel->add_systems("x");
        hel->set_max_jobs(2);
        disp.workerMsgs(worker, msgs);
    }
    auto const quiet = [](const nix::remote::SchedMsg & /*msg*/) -> bool { return true; };
    auto const client = disp.connectClient(quiet, {});
    auto const other = disp.connectClient(quiet, {});
    // The cache key of a Want is its name.
    auto const wants = [&](const Dispatcher::ClientPtr & from, const std::string & drv) -> void {
        nix::remote::ClientMsgs msgs;
        auto * want = msgs.add_msgs()->mutable_want();
        want->set_drv_path(drv);
        want->set_system("x");
        want->add_out_keys(drv);
        disp.clientMsgs(from, msgs);
    };

    wants(client, "run.drv"); // placed: the build the client will cancel
    assert(seen(told, "expect run.drv"));
    wants(client, "gate.drv"); // its lookup waits for `answer`
    assert(seen(asked, "gate.drv"));
    {
        nix::remote::ClientMsgs msgs; // needs no lookup, waits behind gate.drv
        msgs.add_msgs()->mutable_cancel()->set_drv_path("run.drv");
        disp.clientMsgs(client, msgs);
    }
    assert(!revoked());
    disp.clientGone(client); // the stream ends, as after WritesDone
    assert(revoked());
    {
        const std::scoped_lock lock(mtx);
        answer = true;
    }
    cond.notify_all();
    // The one lookup thread comes to this when it is done with gate.drv.
    wants(other, "marker.drv");
    assert(seen(told, "expect marker.drv"));
    {
        const std::scoped_lock lock(mtx);
        assert(!has(told, "expect gate.drv"));
    }
    disp.clientGone(other);
    disp.workerGone(worker);
}

// A client that does not say where its build runs: a.drv is placed here for
// nobody to claim and holds the node's one slot. The old process has built
// it into the node's store: once the placement is unclaimed for longer
// than the builder waits for a call, the builder finishes it as BUILT
// (Builder::checkBuiltWith), and the slot goes to b.drv while the client
// still waits for its build at the old process.
void aPlacementNobodyClaimsWhoseOutputsTheNodeHasFreesItsSlot()
{
    Successor suc(false);
    suc.node.checkBuiltWith(
        [] -> nixgrpc::Builder::Asker {
            return {
                .ask = [](const std::string & drv) -> std::optional<std::vector<std::pair<std::string, uint64_t>>> {
                    if (drv == "a.drv") {
                        return std::vector<std::pair<std::string, uint64_t>>{{"/nix/store/22222222222222222222222222222222-a", 1}};
                    }
                    return std::nullopt;
                },
                .end = [] -> void {}};
        },
        [](const auto & task) -> void { task(); }); // asked at once, on this thread
    suc.flush();
    assert(suc.expected == std::vector<std::string>{"a.drv"});
    suc.clock += nixgrpc::Builder::unclaimedFor();
    suc.node.tick();
    assert(suc.expected == std::vector<std::string>{"a.drv"} && suc.node.holding() == 1);
    suc.clock += nixgrpc::Clock::duration{1}; // one tick of the clock
    suc.node.tick();
    assert(std::holds_alternative<nixgrpc::exec::state::Running>(suc.exe.at(suc.jobA)));
    assert((suc.expected == std::vector<std::string>{"a.drv", "b.drv"}));
}

// A Release from another stream ends a lease that keeps an assigned build:
// it is answered with Released and the number of builds the lease held, and
// the build is revoked on its worker and no longer counts as lingering. A
// lease it never saw is answered with 0. A later Want with the released
// lease keeps nothing: that client's build is revoked as it leaves.
void aReleaseEndsItsLeaseAndIsAnswered()
{
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1");
    farm.wantKeptAndLeave("a.drv", askedS, "chain-1");
    farm.disp.tick();
    assert(farm.series("lingering") == 1 && worker.revoked.empty());
    std::vector<nix::remote::Released> answers;
    auto const releaser = farm.disp.connectClient(
        [&answers](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_released()) {
                answers.push_back(msg.released());
            }
            return true;
        },
        {});
    for (const auto * lease : {"unknown", "chain-1"}) {
        nix::remote::ClientMsgs msgs;
        msgs.add_msgs()->mutable_release()->set_lease_id(lease);
        farm.disp.clientMsgs(releaser, msgs);
    }
    assert(answers.size() == 2);
    assert(answers.at(0).lease_id() == "unknown" && answers.at(0).builds() == 0);
    assert(answers.at(1).lease_id() == "chain-1" && answers.at(1).builds() == 1);
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    farm.disp.tick();
    assert(farm.series("lingering") == 0);
    // Past the hold: a released id is remembered as long as any Want could
    // have asked to keep a build for it (--max-linger).
    farm.nowMs = 2 * holdMs;
    farm.disp.tick();
    farm.wantKeptAndLeave("b.drv", askedS, "chain-1");
    assert((worker.revoked == std::vector<std::string>{"a.drv", "b.drv"}));
    farm.disp.tick();
    assert(farm.series("lingering") == 0);
    farm.disp.clientGone(releaser);
    farm.disp.workerGone(worker.conn);
}

// The other revokes of a build its client asked to keep: when the keeping
// ends (a linger past the hold), when a Release ends the lease that kept it,
// and when its client leaves after a Release of its lease. Once the scheduler
// has told its clients to go to its successor, each ends the build only once
// no call waits for it, as the hold's revoke does.
void aSchedulerThatHandedOverRevokesAKeptBuildOnceUncalled()
{
    for (bool const handedOver : {false, true}) {
        auto const release = [](Farm & farm, const std::string & lease) -> void {
            auto const releaser = farm.disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
            nix::remote::ClientMsgs msgs;
            msgs.add_msgs()->mutable_release()->set_lease_id(lease);
            farm.disp.clientMsgs(releaser, msgs);
            farm.disp.clientGone(releaser);
        };
        {
            Farm farm;
            Session only;
            farm.hello(only.conn, "w:1");
            farm.wantKeptAndLeave("e.drv", 2 * askedS);
            if (handedOver) {
                farm.disp.restarting();
            }
            farm.nowMs = (2 * holdMs) - 1;
            farm.disp.tick();
            assert(only.revoked.empty());
            farm.nowMs = 2 * holdMs;
            farm.disp.tick();
            assert(only.revoked == std::vector<std::string>{"e.drv"});
            assert(only.onceUncalled == std::vector<bool>{handedOver});
            farm.disp.workerGone(only.conn);
        }
        {
            Farm farm;
            Session only;
            farm.hello(only.conn, "w:1");
            farm.wantKeptAndLeave("r.drv", askedS, "lease-r");
            if (handedOver) {
                farm.disp.restarting();
            }
            release(farm, "lease-r");
            assert(only.revoked == std::vector<std::string>{"r.drv"});
            assert(only.onceUncalled == std::vector<bool>{handedOver});
            farm.disp.workerGone(only.conn);
        }
        {
            Farm farm;
            Session only;
            farm.hello(only.conn, "w:1");
            auto const link = farm.disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
            nix::remote::ClientMsgs msgs;
            auto * wnt = msgs.add_msgs()->mutable_want();
            wnt->set_drv_path("l.drv");
            wnt->set_system("x");
            wnt->set_linger_s(askedS);
            wnt->set_lease_id("lease-l");
            farm.disp.clientMsgs(link, msgs);
            // Its client still follows it: the Release revokes nothing yet.
            release(farm, "lease-l");
            assert(only.revoked.empty());
            if (handedOver) {
                farm.disp.restarting();
            }
            farm.disp.clientGone(link);
            assert(only.revoked == std::vector<std::string>{"l.drv"});
            assert(only.onceUncalled == std::vector<bool>{handedOver});
            farm.disp.workerGone(only.conn);
        }
    }
}

// A client asks to have its assigned build kept 300 s and leaves. The
// scheduler's default --max-linger (600 s) grants that: the build is still
// kept, not revoked, once the 60 s hold for the client is over, and is
// revoked when the 300 s are.
void aLingerOutlivesTheHoldUpToMaxLinger()
{
    constexpr uint32_t lingerS = 300;
    constexpr double lingerMs = lingerS * 1000.0;
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1");
    farm.wantKeptAndLeave("a.drv", lingerS);
    farm.nowMs = 2 * holdMs;
    farm.disp.tick();
    assert(worker.revoked.empty() && farm.series("lingering") == 1);
    farm.nowMs = lingerMs - 1;
    farm.disp.tick();
    assert(worker.revoked.empty());
    farm.nowMs = lingerMs;
    farm.disp.tick();
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    assert(farm.series("lingering") == 0);
    farm.disp.workerGone(worker.conn);
}

// A scheduler started with a lower --max-linger grants no more than that:
// a 600 s ask is kept 120 s.
void aLingerIsCappedByMaxLinger()
{
    constexpr double capMs = 2 * holdMs;
    constexpr uint32_t asked = 600;
    nixgrpc::Metrics metrics{""};
    double now = 0;
    Dispatcher disp{
        Dispatcher::Config{
            .defaultSystem = "x",
            .present = {},
            .lookupThreads = 0,
            .nowMs = [&now] -> double { return now; },
            .maxLingerMs = capMs},
        metrics};
    Session worker;
    nix::remote::WorkerMsgs hello;
    auto * hel = hello.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(1);
    disp.workerMsgs(worker.conn, hello);
    auto const client = disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
    nix::remote::ClientMsgs msgs;
    auto * wnt = msgs.add_msgs()->mutable_want();
    wnt->set_drv_path("a.drv");
    wnt->set_system("x");
    wnt->set_linger_s(asked);
    disp.clientMsgs(client, msgs);
    disp.clientGone(client);
    now = capMs - 1;
    disp.tick();
    assert(worker.revoked.empty());
    now = capMs;
    disp.tick();
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    disp.workerGone(worker.conn);
}

// A client that will be back (Want.linger_s) has its build kept once it
// leaves, for no longer than the scheduler's cap: the stats round revokes
// it when the cap is over, not the 600 s asked for. A client that asked for
// nothing has its build revoked once its hold (Core::holdMs) is over.
void testLingerCappedThenRevoked()
{
    constexpr double capMs = 2 * holdMs; // past the hold, so the cap decides
    constexpr uint32_t asked = 600;
    Metrics metrics{""};
    double now = 0;
    Dispatcher disp(
        Dispatcher::Config{
            .defaultSystem = "x86_64-linux",
            .present = {},
            .lookupThreads = 0,
            .nowMs = [&now] -> double { return now; },
            .maxLingerMs = capMs},
        metrics);
    std::atomic<int> revokes{0};
    Dispatcher::Worker worker{
        .send = [&revokes](const SchedCmd & cmd) -> bool {
            if (cmd.has_revoke()) {
                revokes++;
                revokes.notify_all();
            }
            return true;
        },
        .abort = {},
        .id = {}};
    WorkerMsgs hello;
    auto * hel = hello.add_msgs()->mutable_hello();
    hel->set_addr("w0:50051");
    hel->add_systems("x86_64-linux");
    hel->set_max_jobs(2);
    disp.workerMsgs(worker, hello);

    auto const follow = [&disp](const char * drv, uint32_t lingerS) -> Dispatcher::ClientPtr {
        auto client = disp.connectClient([](const SchedMsg &) -> bool { return true; }, {});
        ClientMsgs want;
        auto * wnt = want.add_msgs()->mutable_want();
        wnt->set_drv_path(drv);
        wnt->set_linger_s(lingerS);
        disp.clientMsgs(client, want);
        return client;
    };
    auto const chain = follow("/nix/store/00000000000000000000000000000000-chain.drv", asked);
    auto const plain = follow("/nix/store/11111111111111111111111111111111-plain.drv", 0);
    disp.clientGone(plain);
    now = holdMs - 1;
    disp.tick();
    assert(revokes == 0);
    now = holdMs;
    disp.tick();
    assert(revokes == 1);
    auto const left = now;
    disp.clientGone(chain);
    now = left + capMs - 1;
    disp.tick();
    assert(revokes == 1);
    now = left + capMs;
    disp.tick();
    assert(revokes == 2);
    disp.workerGone(worker);
}

// What the dispatcher logs (on stderr) while `run` runs.
// Through a pipe: the few lines a tick logs fit in its buffer.
template<typename F>
auto logged(const F & run) -> std::string
{
    constexpr size_t chunk = 256;
    static_cast<void>(std::fflush(stderr));
    std::array<int, 2> fds{};
    int const piped = ::pipe(fds.data());
    int const saved = ::dup(STDERR_FILENO);
    assert(piped == 0 && saved >= 0);
    static_cast<void>(::dup2(fds.at(1), STDERR_FILENO));
    run();
    static_cast<void>(std::fflush(stderr));
    static_cast<void>(::dup2(saved, STDERR_FILENO));
    static_cast<void>(::close(saved));
    static_cast<void>(::close(fds.at(1)));
    std::string out;
    std::array<char, chunk> buf{};
    for (ssize_t got = ::read(fds.at(0), buf.data(), buf.size()); got > 0;
         got = ::read(fds.at(0), buf.data(), buf.size())) {
        out.append(buf.data(), static_cast<size_t>(got));
    }
    static_cast<void>(::close(fds.at(0)));
    return out;
}

// A client's stream breaks while its build runs: the build is held for its
// return and revoked once the hold is over, and that end is logged as
// event=hold_expired, as a lease's end is as linger_expired.
void aHoldsEndIsLogged()
{
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1");
    farm.want("h.drv");
    farm.disp.clientGone(farm.client);
    farm.nowMs = holdMs - 1;
    auto const before = logged([&farm] -> void { farm.disp.tick(); });
    assert(!before.contains("event=hold_expired") && worker.revoked.empty());
    farm.nowMs = holdMs;
    auto const after = logged([&farm] -> void { farm.disp.tick(); });
    assert(after.contains("event=hold_expired drv=h.drv"));
    assert(worker.revoked == std::vector<std::string>{"h.drv"});
    farm.disp.workerGone(worker.conn);
}

// A kept build's linger runs out with nothing else going on: the stats
// thread revokes it, and the Revoke must reach a worker whose send only
// queues the write for after the unlock, as WorkerSession's does
// (sched-reactor.hh: afterUnlock(writeNext)). The stats thread takes its
// Lock afresh each round, and that Lock's release runs the queue: with one
// Lock held across rounds the queued write waits for some other thread's
// unlock. Its client's stream ends while the build is assigned, so the
// build is also held for that client (Core::holdMs) and kept until the
// later of the two: the wait runs past the hold.
void anExpiryRevokeReachesAWorkerThatWritesAfterTheUnlock()
{
    constexpr double capMs = 1000;
    constexpr uint32_t lingerS = 600;
    nixgrpc::Metrics metrics{""};
    // No clock of the test's: the stats thread runs the rounds.
    Dispatcher disp{
        Dispatcher::Config{.defaultSystem = "x", .present = {}, .lookupThreads = 0, .maxLingerMs = capMs}, metrics};
    std::atomic<int> written{0};
    Dispatcher::Worker worker{
        .send = [&disp, &written](const nix::remote::SchedCmd & cmd) ABSL_EXCLUSIVE_LOCKS_REQUIRED(disp.sendLock()) -> bool {
            if (cmd.has_revoke()) {
                disp.afterUnlock([&written] -> void {
                    written++;
                    written.notify_all();
                });
            }
            return true;
        },
        .abort = {},
        .id = {}};
    nix::remote::WorkerMsgs hello;
    auto * hel = hello.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->set_max_jobs(1);
    disp.workerMsgs(worker, hello);
    auto const client = disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
    nix::remote::ClientMsgs msgs;
    auto * wnt = msgs.add_msgs()->mutable_want();
    wnt->set_drv_path("a.drv");
    wnt->set_system("x");
    wnt->set_linger_s(lingerS);
    wnt->set_lease_id("chain-1");
    disp.clientMsgs(client, msgs);
    disp.clientGone(client);
    assert(written == 0);
    // Past the hold, thirty stats rounds more is a failure, not a wait.
    constexpr auto poll = std::chrono::milliseconds(100);
    auto const deadline = std::chrono::steady_clock::now()
                          + std::chrono::milliseconds(static_cast<int64_t>(nixgrpc::sched::Core::holdMs))
                          + std::chrono::seconds(30);
    while (written == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(poll);
    }
    assert(written == 1 && "the expiry's Revoke did not reach the worker");
    disp.workerGone(worker);
}

// A chain's build kept for its lease (Want.lease_id) takes its worker's slot
// and shows as the sixth series of its feature set, `lingering`. A Release
// from another stream ends the lease: answered with Released and the number
// of builds it held, the build revoked on its worker. Revoked, the build
// holds its slot until its Done. Once its worker is gone, the feature set's
// six series read 0 or are gone, on the stats thread's next round
// (workerGone does not force an export).
void aRevokedBuildHoldsItsSlotUntilItsDone()
{
    constexpr uint32_t lingerS = 600;
    // The stats thread exports a round at a time: nothing to wait on but the series.
    constexpr auto poll = std::chrono::milliseconds(100);
    nixgrpc::Metrics metrics{""};
    // No clock of the test's: the stats thread runs the rounds.
    Dispatcher disp{
        Dispatcher::Config{.defaultSystem = "x", .present = {}, .lookupThreads = 0, .maxLingerMs = defaultCapMs},
        metrics};
    Session worker;
    nix::remote::WorkerMsgs hello;
    auto * hel = hello.add_msgs()->mutable_hello();
    hel->set_addr("w:1");
    hel->add_systems("x");
    hel->add_features("kvm");
    hel->set_max_jobs(1);
    disp.workerMsgs(worker.conn, hello);
    auto const series = [&metrics](const char * kind) -> std::optional<double> {
        return metrics.schedSystemNow("x", "kvm", kind);
    };
    auto const link = disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
    nix::remote::ClientMsgs msgs;
    auto * wnt = msgs.add_msgs()->mutable_want();
    wnt->set_drv_path("a.drv");
    wnt->set_system("x");
    wnt->add_required_features("kvm");
    wnt->set_linger_s(lingerS);
    wnt->set_lease_id("chain-1");
    disp.clientMsgs(link, msgs);
    disp.clientGone(link);
    // Exported within a round of the stats thread (Dispatcher::exportStats,
    // one a second). Thirty rounds more than it must wait is a failure.
    constexpr auto rounds = std::chrono::seconds(30);
    auto const within = [&](const auto & done, std::chrono::milliseconds after = {}) -> bool {
        auto const deadline = std::chrono::steady_clock::now() + after + rounds;
        while (!done() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(poll);
        }
        return done();
    };
    auto const settle = [&](const char * kind, double value) -> void {
        assert(within([&] -> bool { return series(kind) == value; }) && "the stats thread did not export the series");
    };
    settle("lingering", 1);
    assert(series("lingering") == 1 && series("running") == 1 && series("slots") == 1);
    assert(worker.revoked.empty());

    std::vector<nix::remote::Released> answers;
    auto const releaser = disp.connectClient(
        [&answers](const nix::remote::SchedMsg & msg) -> bool {
            if (msg.has_released()) {
                answers.push_back(msg.released());
            }
            return true;
        },
        {});
    for (const auto * lease : {"unknown", "chain-1"}) {
        nix::remote::ClientMsgs release;
        release.add_msgs()->mutable_release()->set_lease_id(lease);
        disp.clientMsgs(releaser, release);
    }
    assert(answers.size() == 2);
    assert(answers.at(0).lease_id() == "unknown" && answers.at(0).builds() == 0);
    assert(answers.at(1).lease_id() == "chain-1" && answers.at(1).builds() == 1);
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    // Revoked, it holds its slot until its Done: running, no longer lingering.
    settle("lingering", 0);
    assert(series("lingering") == 0 && series("free") == 0 && series("running") == 1);
    disp.clientGone(releaser);

    disp.workerGone(worker.conn);
    // A feature set nobody offered or asked for has no series: absent, not 0.
    assert(!metrics.schedSystemNow("x", "gpu", "free").has_value());
    auto const kinds = {"queued", "unplaceable", "running", "slots", "free", "lingering"};
    assert(
        within([&] -> bool {
            return std::ranges::all_of(kinds, [&](const char * kind) -> bool { return series(kind).value_or(0) == 0; });
        }, std::chrono::milliseconds(static_cast<int64_t>(holdMs))) // its build is held first
        && "a gone worker's series still read more than 0");
}

// A Release of a lease whose client still follows its build revokes
// nothing: the build runs on for that client. Once that client's stream
// ends, no lease keeps the build and no hold does (its chain said nobody
// comes back): it is revoked.
void aReleaseWhileItsClientFollowsRevokesAtItsLeaving()
{
    constexpr uint32_t lingerS = 600;
    Farm farm;
    Session worker;
    farm.hello(worker.conn, "w:1");
    auto const link = farm.disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
    nix::remote::ClientMsgs want;
    auto * wnt = want.add_msgs()->mutable_want();
    wnt->set_drv_path("a.drv");
    wnt->set_system("x");
    wnt->set_linger_s(lingerS);
    wnt->set_lease_id("chain-1");
    farm.disp.clientMsgs(link, want);
    assert(worker.expected == std::vector<std::string>{"a.drv"});
    auto const releaser = farm.disp.connectClient([](const nix::remote::SchedMsg &) -> bool { return true; }, {});
    nix::remote::ClientMsgs release;
    release.add_msgs()->mutable_release()->set_lease_id("chain-1");
    farm.disp.clientMsgs(releaser, release);
    assert(worker.revoked.empty());
    farm.disp.clientGone(link);
    assert(worker.revoked == std::vector<std::string>{"a.drv"});
    farm.disp.clientGone(releaser);
    farm.disp.workerGone(worker.conn);
}

} // namespace

auto main() -> int
try {
    aBuildInFlightOnThePredecessorTakesNoSlotHere();
    aBuildLostWithThePredecessorIsPlacedHere();
    aBuildInFlightIsPlacedForAnotherClientInItsTurn();
    aBuildInFlightIsPlacedOnlyWhileAnotherClientWantsIt();
    twoClientsThatRunWhatTheOtherWaitsForAreBothServed();
    aWantForAPlacedBuildEndsWhatItsClientSaidBefore();
    aSchedulerThatHandedOverRevokesOnceUncalled();
    anExpiryRevokeReachesAWorkerThatWritesAfterTheUnlock();
    aRevokedBuildHoldsItsSlotUntilItsDone();
    aReleaseWhileItsClientFollowsRevokesAtItsLeaving();
    aKeptAssignedBuildIsCountedAndRevokedOnce();
    aKeptWaitingBuildsEndIsExported();
    testKeptQueuedExpiryExported();
    aClientBackForAKeptBuildIsToldUnplaceable();
    aClientAfterTheKeptTimeIsToldUnplaceable();
    aReleaseEndsItsLeaseAndIsAnswered();
    aSchedulerThatHandedOverRevokesAKeptBuildOnceUncalled();
    aLingerOutlivesTheHoldUpToMaxLinger();
    aLingerIsCappedByMaxLinger();
    testLingerCappedThenRevoked();
    aHoldsEndIsLogged();
    aReconnectKeepsItsBuildUntilItsNewSessionEnds();
    testOldSessionEndKeepsTheReconnectedWorker();
    aReplacedSessionsLateDoneLeavesTheNewPlacement();
    aSystemWithOnlyTunnelledBuildersGetsTheDialledOnes();
    aSystemWithoutBuildersGetsEveryBuilder();
    aClientThatCannotReachItsWorkerIsSentElsewhere(false);
    aClientThatCannotReachItsWorkerIsSentElsewhere(true);
    aClientNamesTheRefusedAssignmentInBothFields();
    aBounceOffTheOnlyWorkerLeavesNoSlotTaken();
    aWorkerThatRestedGetsItsDerivationBack();
    aLoadWithMaxJobsChangesTheSlots();
    aWorkersMachinesReachTheScheduler();
    loadRestoresSlotsAfterDrainingHello();
    aBuiltinTakesNoMachineSlot();
    aBuildOnlyAwayMachinesRunWaits();
    aFailingWorkerIsRested();
    aLoadSaysPublishFailingInFieldTwo();
    aBuilderThatCannotPublishIsKeptOutOfTheWay();
    aBuildOnlyItsWorkerNamesIsRevokedAfterTheHold();
    aBuilderThatGreetsWhileDrainingSaysItCannotPublish();
    aCapacityLoadKeepsAFailingBuilderFailing();
    aBuildGivenBackForAFailureOfItsWorkerWaitsForTheOther();
    aBuildGivenBackForAMissingInputDoesNotWaitForABusyWorker();
    loopbackWorkerMayAnswerACommand();
    endOfADroppedSessionKeepsTheNewOne();
    endOfAReplacedSessionKeepsTheNewOne();
    aReplacedSessionIsNoLongerHeard();
    testReplacedSessionAfterTheWorkerLeft();
    testLateFirstHelloEndsInAReconnect();
    dropPlacesItsWorkElsewhere();
    aBuilderThatGreetsDrainingIsPlacedNothing();
    aMessageThatFailsRefusesItsClient();
    aCancelAfterARefusalCounts();
    uploadsThatFailGiveUpWhileAnotherFollows();
    aClientsMessagesAreAppliedInTheirOrder();
    aCancelIsNotPassedByALaterWant();
    aCancelBehindALookupCountsWhenTheStreamEnds();
    aPlacementNobodyClaimsWhoseOutputsTheNodeHasFreesItsSlot();
    return 0;
} catch (std::exception &) {
    return 1;
}
