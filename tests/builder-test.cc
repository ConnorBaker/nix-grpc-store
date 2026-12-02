// A worker can have more than one reason to take no builds. It tells the
// scheduler it takes builds again only when the last one is gone, and its
// metric shows which ones hold.

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <future>
#include <ios>
#include <memory>
#include <mutex>
#include <optional>
#include <print>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <unistd.h>

#include "builder.hh"
#include "logfmt.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"
#include "scheduler.hh"

namespace {

using nix::remote::Done;
using nixgrpc::Builder;
using nixgrpc::Clock;

// A scheduler ends a session whose first message is not Hello.
auto greetsFirst() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    std::vector<bool> hellos;
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        for (const auto & msg : msgs.msgs()) {
            hellos.push_back(msg.has_hello());
        }
        return true;
    });
    builder.setUnavailable(Builder::Unavailable::lowDisk, true);
    builder.greet();
    return hellos == std::vector<bool>{true, false};
}

constexpr std::chrono::seconds hung{20}; // N13's bound on a settled placement's Done
constexpr std::chrono::seconds atOnce{2}; // well below the wait for a late assignment

auto expectOf(uint64_t assignId, const std::string & drv = "a.drv") -> nix::remote::Expect
{
    nix::remote::Expect exp;
    exp.set_drv_path(drv);
    exp.set_assign_id(assignId);
    return exp;
}

// A Revoke of a.drv: from a scheduler handing over if `onceUncalled`,
// otherwise outright.
auto revokeOf(bool onceUncalled) -> nix::remote::Revoke
{
    nix::remote::Revoke rev;
    rev.set_drv_path("a.drv");
    rev.set_once_uncalled(onceUncalled);
    return rev;
}

// The scheduler tells the worker and the client at the same time, on two
// streams. The client's call may be the first to arrive.
auto earlyCallWaits() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    auto call = std::async(std::launch::async, [&] -> bool { return builder.claim("a.drv", 2); });
    // Until the call waits; one that ended first did not.
    while (metrics.eventCounter("expect_wait").Value() < 1) {
        if (call.wait_for(std::chrono::milliseconds(1)) == std::future_status::ready) {
            return false;
        }
    }
    // The call waits Builder::expectLag (5 s) on the real clock, a product
    // constant: a stall that long between these two lines fails this test on
    // correct code. Kept, as the product's bound.
    builder.onExpect(expectOf(2));
    return call.get() && metrics.eventCounter("expect_late").Value() == 1;
}

// The worker read a later assignment already, so this one is not on its way:
// the call is refused without waiting for it.
auto staleCallIsRefusedAtOnce() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(2));
    return !builder.claim("b.drv", 1) && metrics.eventCounter("expect_wait").Value() == 0;
}

constexpr uint64_t silent = 1800; // the build's --max-silent-time
constexpr uint64_t otherSilent = 1200;
constexpr uint64_t check = nixgrpc::Expected::Shared::checkMode;

// A second caller attaches to a running build, with the given mode and
// limits. Does it take the result of the build, run in `mode` and ended with
// `outcome`?
auto attacherTakes(nix::remote::Done::Outcome outcome, const std::array<uint64_t, 3> & want, uint64_t mode = 0) -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(1));
    auto const owner = builder.admit("a.drv");
    if (!owner) {
        return false;
    }
    owner->shared->settings = {mode, 0, silent};
    auto const attacher = builder.admit("a.drv");
    builder.finished("a.drv", outcome, {}, "result");
    return attacher && attacher->attach && attacher->shared->serves(want);
}

// A changed slot count goes out once, in a Load that repeats the drain state.
// Before a session there is nothing to send: the Hello says it.
auto slotCountChangeIsSentOnce() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    std::vector<nix::remote::WorkerMsg> sent;
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        sent.append_range(msgs.msgs());
        return true;
    });
    builder.setMaxJobs(2);
    builder.greet();
    builder.setUnavailable(Builder::Unavailable::lowDisk, true);
    builder.setMaxJobs(3);
    builder.setMaxJobs(3);
    return sent.size() == 3 && sent.at(0).hello().max_jobs() == 2 && sent.at(2).load().draining()
           && sent.at(2).load().max_jobs() == 3;
}

// One tick of the clock past the builder's wait for a call.
constexpr auto unclaimedTooLong = Builder::unclaimedFor() + Clock::duration{1};

using Outputs = Builder::Outputs;

// Asks the store at once, on the tick's own thread.
auto const runNow = [](const std::function<void()> & task) -> void { task(); };

// A client that came for its build may still upload the closure before it
// calls again. Its assignment is not one nobody came for.
auto claimedAssignmentIsKept() -> bool
{
    nixgrpc::Metrics metrics{""};
    auto now = nixgrpc::Clock::now();
    Builder builder(
        {.advertise = "w:0",
         .systems = {"x86_64-linux"},
         .features = {},
         .maxJobs = 1,
         .now = [&] -> nixgrpc::Clock::time_point { return now; }},
        metrics);
    std::vector<std::string> givenBack;
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        for (const auto & msg : msgs.msgs()) {
            if (msg.has_done()) {
                givenBack.push_back(msg.done().drv_path());
            }
        }
        return true;
    });
    auto unclaimed = expectOf(3);
    unclaimed.set_drv_path("b.drv");
    builder.onExpect(expectOf(2));
    builder.onExpect(unclaimed);
    if (!builder.claim("a.drv", 2)) {
        return false;
    }
    now += unclaimedTooLong;
    builder.tick();
    return givenBack == std::vector<std::string>{"b.drv"} && builder.holding() == 1;
}

// The scheduler hears of the builder's machines in the Hello, and of a
// change in a Load that states them all, an empty list too. Before a
// session there is nothing to send, and a builder without machines says
// nothing of them.
auto tellsItsMachines() -> bool
{
    std::vector<nixgrpc::sched::Machine> const one{{.systems = {{"x86_64-linux", {"kvm"}}}, .jobs = 1}};
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 4}, metrics);
    std::vector<nix::remote::WorkerMsg> sent;
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        sent.append_range(msgs.msgs());
        return true;
    });
    builder.setMachines(one);
    builder.greet();
    builder.setMachines(one);
    builder.setMachines({});
    builder.setMaxJobs(3);
    builder.greet();
    if (sent.size() != 4 || builder.machineCount() != 0) {
        return false;
    }
    // A Load always states the drain: the one with the machines repeats it.
    builder.setUnavailable(Builder::Unavailable::lowDisk, true);
    builder.setMachines(one);
    builder.setMaxJobs(2);
    // The scheduler takes the machines with max_jobs: each Load of either has both.
    constexpr size_t allSent = 7;
    const auto & said = sent.at(0).hello().machines();
    return said.size() == 1 && said.Get(0).jobs() == 1 && said.Get(0).systems().at("x86_64-linux").features().Get(0) == "kvm"
           && sent.at(1).load().max_jobs() == 4 && sent.at(1).load().machines().empty()
           && sent.at(2).load().max_jobs() == 3 && sent.at(2).load().machines().empty()
           && sent.at(3).hello().machines().empty() && builder.machineCount() == 1
           && sent.size() == allSent && sent.at(sent.size() - 2).load().machines().size() == 1
           && sent.at(sent.size() - 2).load().max_jobs() == 3 && sent.at(sent.size() - 2).load().draining()
           && sent.back().load().machines().size() == 1 && sent.back().load().max_jobs() == 2;
}

// The scheduler hears of the builder's farm: in the Hello, and on a change,
// in a Load with max_jobs, which carries all of it.
auto tellsFarm() -> bool
{
    using Farm = std::vector<nixgrpc::sched::Machine>;
    Farm const one{{.systems = {{"aarch64-linux", {}}}, .jobs = 1}};
    Farm const two{
        {.systems = {{"aarch64-linux", {}}}, .jobs = 2},
        {.systems = {{"x86_64-linux", {"kvm"}}, {"i686-linux", {}}}, .jobs = 3}};
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux", "aarch64-linux"}, .features = {}, .maxJobs = 4}, metrics);
    builder.setMachines(one);
    std::vector<Farm> told;
    auto const farmOf = [](const auto & machines) -> Farm {
        Farm farm;
        for (const auto & machine : machines) {
            nixgrpc::sched::Machine mach{.systems = {}, .jobs = machine.jobs()};
            for (const auto & [system, offered] : machine.systems()) {
                mach.systems.emplace(system, std::vector<std::string>(offered.features().begin(), offered.features().end()));
            }
            farm.push_back(std::move(mach));
        }
        return farm;
    };
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        for (const auto & msg : msgs.msgs()) {
            if (msg.has_hello()) {
                told.push_back(farmOf(msg.hello().machines()));
            } else if (msg.has_load() && msg.load().has_max_jobs()) {
                told.push_back(farmOf(msg.load().machines()));
            }
        }
        return true;
    });
    builder.greet();
    builder.setMachines(one);
    builder.setMachines(two);
    builder.setMachines({});
    return told == std::vector<Farm>{one, two, {}};
}

// A broken call does not end its build, whoever made it: only the
// scheduler does, by a Revoke.
auto aBrokenCallEndsNoBuild() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(1));
    auto const first = builder.admit("a.drv");
    if (!first) {
        return false;
    }
    auto const second = builder.admit("a.drv");
    return second && second->attach && !first->shared->uncalled(true);
}

// Asks with `ask`, on a connection with nothing to end.
auto askWith(const Builder::BuiltHere & ask) -> Builder::NewAsker
{
    return [ask] -> Builder::Asker { return {.ask = ask, .end = [] -> void {}}; };
}

// A builder on a clock the test moves, and the Dones it sends.
struct Quiet
{
    nixgrpc::Metrics metrics{""};
    Clock::time_point now = Clock::now();
    Builder builder{
        {.advertise = "w:0",
         .systems = {"x86_64-linux"},
         .features = {},
         .maxJobs = 2,
         .now = [this] -> Clock::time_point { return now; }},
        metrics};
    std::vector<Done> dones;

    Quiet()
    {
        builder.setSend([this](const nix::remote::WorkerMsgs & msgs) -> bool {
            for (const auto & msg : msgs.msgs()) {
                if (msg.has_done()) {
                    dones.push_back(msg.done());
                }
            }
            return true;
        });
        builder.greet();
    }
};

// A placement nobody claims for expectTimeout, whose outputs this node's
// store has (a predecessor built them for a client that never calls here),
// is finished as BUILT with those outputs, not given back to be placed
// again. One a client claimed is its call's to finish, whatever the store
// says.
auto unclaimedBuiltHereIsFinished() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    std::vector<std::string> asked;
    constexpr uint64_t narSize = 7;
    builder.checkBuiltWith(
        askWith([&](const std::string & drv) -> std::optional<Outputs> {
            asked.push_back(drv);
            return Outputs{{"/nix/store/" + drv + "-out", narSize}};
        }),
        runNow);
    builder.onExpect(expectOf(1, "a.drv"));
    builder.onExpect(expectOf(2, "b.drv"));
    builder.claim("b.drv");
    builder.tick();
    // A client may still call: not asked yet.
    if (!quiet.dones.empty() || !asked.empty()) {
        return false;
    }
    quiet.now += unclaimedTooLong;
    builder.tick();
    return asked == std::vector<std::string>{"a.drv"} && quiet.dones.size() == 1
           && quiet.dones.at(0).drv_path() == "a.drv" && quiet.dones.at(0).assign_id() == 1
           && quiet.dones.at(0).outcome() == Done::BUILT && quiet.dones.at(0).outputs_size() == 1
           && quiet.dones.at(0).outputs(0).nar_size() == narSize && builder.holding() == 1;
}

// The store is asked outside the builder's lock. A client that claims the
// drv meanwhile builds it: the probe's answer does not end its claim.
auto aClaimDuringTheProbeKeepsIt() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    builder.checkBuiltWith(
        askWith([&](const std::string & drv) -> std::optional<Outputs> {
            builder.claim(drv);
            return Outputs{{"/nix/store/" + drv + "-out", 1}};
        }),
        runNow);
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    builder.tick();
    return quiet.dones.empty() && builder.holding() == 1;
}

// The drv is placed here again while the store is asked: the answer is for
// the placement asked about, not for the newer one, even once that is due
// too; the newer one is asked about and finished in its own name. The asks
// run when the test says.
auto aPlacementDuringTheProbeIsFinishedAsItself() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    std::vector<std::function<void()>> asks;
    builder.checkBuiltWith(
        askWith([](const std::string & drv) -> std::optional<Outputs> { return Outputs{{"/nix/store/" + drv + "-out", 1}}; }),
        [&](const std::function<void()> & task) -> void { asks.push_back(task); });
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    builder.tick();
    builder.onExpect(expectOf(2, "a.drv"));
    quiet.now += unclaimedTooLong;
    asks.at(0)(); // the answer for the first placement comes in now
    builder.tick();
    if (asks.size() != 2 || !quiet.dones.empty() || builder.holding() != 1) {
        return false;
    }
    asks.at(1)();
    builder.tick();
    return quiet.dones.size() == 1 && quiet.dones.at(0).assign_id() == 2 && builder.holding() == 0;
}

// A nix-daemon that took the connection and never answers the question
// (the daemon watch's handshake passes). The serve loop pets systemd's
// watchdog and ticks the builder: a tick does not wait for the store, the
// placement is given back once unclaimed for twice the wait for a call, as
// one the store never answered for, the ask is ended then (its connection
// shut down, here: `end`), and the builder goes away at once. Every wait
// here is bounded; the store is let go at the end.
struct NeverAnswered
{
    bool costsNoPlacement = false;
    int asks = 0; // connections asked on while the store hangs, over two ticks
    bool askEnds = false;
};

auto aStoreThatNeverAnswers() -> NeverAnswered
{
    auto quiet = std::make_unique<Quiet>();
    auto & builder = quiet->builder;
    // What the store saw; shared with ask threads that may outlive this.
    struct Seen
    {
        std::mutex mutex;
        std::condition_variable changed;
        int connections = 0;
        int asks = 0;
        int returned = 0;
        bool ended = false;    // the connection was shut down
        bool released = false; // the test lets the store go
    };
    auto seen = std::make_shared<Seen>();
    auto const wait = [&](std::chrono::seconds bound, auto until) -> void {
        std::unique_lock lock(seen->mutex);
        seen->changed.wait_for(lock, bound, until);
    };
    auto const silent = [seen](const std::string &) -> std::optional<Outputs> {
        std::unique_lock lock(seen->mutex);
        seen->asks++;
        seen->changed.notify_all();
        seen->changed.wait(lock, [&] -> bool { return seen->ended || seen->released; });
        seen->returned++;
        seen->changed.notify_all();
        if (seen->ended) {
            throw std::runtime_error("the connection was shut down");
        }
        return std::nullopt;
    };
    builder.checkBuiltWith([seen, silent] -> Builder::Asker {
        {
            std::scoped_lock const lock(seen->mutex);
            seen->connections++;
        }
        return {.ask = silent, .end = [seen] -> void {
                    std::scoped_lock const lock(seen->mutex);
                    seen->ended = true;
                    seen->changed.notify_all();
                }};
    });
    builder.onExpect(expectOf(1, "a.drv"));
    quiet->now += unclaimedTooLong;
    // A step that does not return in time is not waited for again: the
    // store is let go first, and only then does its future wait.
    std::future<void> step;
    auto const returns = [&](const std::function<void()> & what) -> bool {
        step = std::async(std::launch::async, what);
        return step.wait_for(atOnce) == std::future_status::ready;
    };
    bool const asking = returns([&] -> void { builder.tick(); }) && quiet->dones.empty() && builder.holding() == 1;
    // The ask is out, blocked on the store, before the next tick.
    wait(hung, [&] -> bool { return seen->asks >= 1; });
    bool given = false;
    bool gone = false;
    if (asking) {
        quiet->now += Builder::unclaimedFor();
        given = returns([&] -> void { builder.tick(); }) && quiet->dones.size() == 1
                && quiet->dones.at(0).outcome() == Done::GIVEN_BACK && quiet->dones.at(0).reason() == Done::UNREACHABLE
                && builder.holding() == 0;
    }
    if (given) {
        // The ask was ended with the give-back: it returns, within hung.
        wait(hung, [&] -> bool { return seen->returned >= 1; });
    }
    NeverAnswered result;
    {
        std::scoped_lock const lock(seen->mutex);
        result.asks = seen->connections; // one ask out at a time: one connection
        result.askEnds = seen->returned >= 1;
    }
    if (given) {
        gone = returns([&] -> void { quiet.reset(); });
    }
    {
        std::scoped_lock const lock(seen->mutex);
        seen->released = true;
        seen->changed.notify_all();
    }
    step = {};
    wait(hung, [&] -> bool { return seen->returned == seen->asks; });
    result.costsNoPlacement = given && gone;
    return result;
}

// A placement nobody claimed for expectTimeout whose outputs the store does
// not have is given back, as the tick gives back every such placement on a
// builder that cannot ask.
auto anUnclaimedPlacementNotBuiltHereIsGivenBack() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    builder.checkBuiltWith(askWith([](const std::string &) -> std::optional<Outputs> { return std::nullopt; }), runNow);
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    builder.tick();
    return quiet.dones.size() == 1 && quiet.dones.at(0).drv_path() == "a.drv" && quiet.dones.at(0).assign_id() == 1
           && quiet.dones.at(0).outcome() == Done::GIVEN_BACK && quiet.dones.at(0).reason() == Done::UNREACHABLE
           && builder.holding() == 0;
}

// A failed ask ends its batch: the batch's connection is not asked on
// again, and no other is opened for it. The next batch asks anew, on a
// connection of its own.
auto aFailedAskEndsItsBatch() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    int connections = 0;
    int asks = 0;
    builder.checkBuiltWith(
        [&] -> Builder::Asker {
            ++connections;
            return {
                .ask = [&](const std::string & drv) -> std::optional<Outputs> {
                    if (asks++ == 0) {
                        throw std::runtime_error("the nix-daemon hung up");
                    }
                    return Outputs{{"/nix/store/" + drv + "-out", 1}};
                },
                .end = [] -> void {}};
        },
        runNow);
    auto const round = [&] -> bool {
        try {
            builder.tick();
            return true;
        } catch (...) {
            return false;
        }
    };
    builder.onExpect(expectOf(1, "a.drv"));
    builder.onExpect(expectOf(2, "b.drv"));
    quiet.now += unclaimedTooLong;
    if (!round() || connections != 1 || asks != 1) {
        return false;
    }
    return round() && connections == 2 && asks == 3 && quiet.dones.size() == 2;
}

// On the ask's thread an exception would end the process. A store that
// fails the question, or a Done that does not go out, costs a round only:
// no Done, the placements still held and asked about again next round.
auto aFailedAskOrSendKeepsThePlacement() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    int asks = 0;
    builder.checkBuiltWith(
        askWith([&](const std::string & drv) -> std::optional<Outputs> {
            if (asks++ == 0) {
                throw std::runtime_error("the nix-daemon hung up");
            }
            return Outputs{{"/nix/store/" + drv + "-out", 1}};
        }),
        runNow);
    auto const round = [&] -> bool {
        try {
            builder.tick();
            return true;
        } catch (...) {
            return false;
        }
    };
    builder.onExpect(expectOf(1, "a.drv"));
    builder.onExpect(expectOf(2, "b.drv"));
    quiet.now += unclaimedTooLong;
    if (!round() || !quiet.dones.empty() || builder.holding() != 2) {
        return false;
    }
    if (!round() || quiet.dones.size() != 2 || builder.holding() != 0) {
        return false;
    }
    bool sendFails = true;
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        for (const auto & msg : msgs.msgs()) {
            if (msg.has_done()) {
                if (std::exchange(sendFails, false)) {
                    throw std::runtime_error("the dispatcher threw");
                }
                quiet.dones.push_back(msg.done());
            }
        }
        return true;
    });
    builder.onExpect(expectOf(3, "c.drv"));
    quiet.now += unclaimedTooLong;
    if (!round() || quiet.dones.size() != 2 || builder.holding() != 1) {
        return false;
    }
    return round() && quiet.dones.size() == 3 && quiet.dones.back().drv_path() == "c.drv"
           && quiet.dones.back().assign_id() == 3 && builder.holding() == 0;
}

// A builder with a.drv expected, and the Dones it sends.
struct Revokable
{
    nixgrpc::Metrics metrics{""};
    Builder builder{{.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics};
    std::vector<Done> dones;

    Revokable()
    {
        builder.setSend([this](const nix::remote::WorkerMsgs & msgs) -> bool {
            for (const auto & msg : msgs.msgs()) {
                if (msg.has_done()) {
                    dones.push_back(msg.done());
                }
            }
            return true;
        });
        builder.onExpect(expectOf(1));
    }

    // From a scheduler handing over (Revoke.once_uncalled).
    void revokeOnceUncalled()
    {
        builder.onRevoke(revokeOf(true));
    }
};

// A build that does not run yet has no call that could wait for it: a revoke
// once uncalled revokes it at once, as any Revoke does.
auto aRevokeOnceUncalledEndsABuildNotRunning() -> bool
{
    Revokable rev;
    rev.revokeOnceUncalled();
    return rev.dones.size() == 1 && rev.dones.front().outcome() == Done::CANCELLED && !rev.builder.admit("a.drv");
}

// A running build is only marked: it runs on while its owner's caller is
// there, and is to end once that caller is gone.
auto aRevokeOnceUncalledMarksARunningBuild() -> bool
{
    Revokable rev;
    auto const owner = rev.builder.claim("a.drv", 1) ? rev.builder.admit("a.drv") : std::nullopt;
    if (!owner) {
        return false;
    }
    rev.revokeOnceUncalled();
    return rev.dones.empty() && owner->shared->revokeOnceUncalled && !owner->shared->revoked
           && !owner->shared->uncalled(false) && owner->shared->uncalled(true);
}

// A scheduler handing over revokes a build once no call waits for it
// (Revoke.once_uncalled): a kept build then ends when its caller is gone, and
// not while it waits.
auto aRevokeOnceUncalledMarksAKeptBuild() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(1));
    auto const first = builder.admit("a.drv");
    if (!first || first->shared->uncalled(true)) {
        return false;
    }
    builder.onRevoke(revokeOf(true));
    auto const & shared = *first->shared;
    return !shared.revoked && shared.revokeOnceUncalled && !shared.uncalled(false) && shared.uncalled(true);
}

// A call that attaches waits for the build from the moment it is admitted,
// before it gets to wait: a build revoked once uncalled whose owner's caller
// is gone must not end in between. Once the attached call is over, it ends.
auto anAttachedCallKeepsARevokedBuildFromItsAdmission() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(1));
    auto const owner = builder.admit("a.drv");
    if (!owner) {
        return false;
    }
    builder.onRevoke(revokeOf(true));
    auto attacher = builder.admit("a.drv");
    if (!attacher || !attacher->attach || owner->shared->uncalled(true)) {
        return false;
    }
    attacher.reset();
    return owner->shared->uncalled(true);
}

// The owner's cancel poll that ends such a build uncalled marks it so.
auto anEndUncalledIsMarked() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(1));
    auto const first = builder.admit("a.drv");
    if (!first) {
        return false;
    }
    builder.onRevoke(revokeOf(true));
    auto & shared = *first->shared;
    return !shared.endsUncalled(false) && !shared.endedUncalled && shared.endsUncalled(true) && shared.endedUncalled;
}

// A running build revoked once uncalled, outright, or both, ends cancelled;
// one revoke ended it, counted once however it came, and a build no revoke
// ended counts none. Only an outright one tells its caller it was superseded.
auto revokedEndsCountOnce() -> bool
{
    for (bool const onceUncalled : {false, true}) {
        for (bool const outright : {false, true}) {
            nixgrpc::Metrics metrics{""};
            Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
            builder.onExpect(expectOf(1));
            auto const owner = builder.admit("a.drv");
            if (!owner) {
                return false;
            }
            if (onceUncalled) {
                builder.onRevoke(revokeOf(true));
            }
            static_cast<void>(owner->shared->endsUncalled(true));
            if (outright) {
                builder.onRevoke(revokeOf(false));
            }
            builder.finished("a.drv", nix::remote::Done::CANCELLED, {}, {});
            bool const superseded = builder.endedCancelled(*owner->shared, "a.drv");
            double const want = onceUncalled || outright ? 1 : 0;
            if (metrics.eventCounter("revoked").Value() != want || superseded != outright) {
                return false;
            }
        }
    }
    return true;
}

// A change of publishing is said in the builder's own log (stderr), both ways.
auto aChangeOfPublishingIsLogged() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    // Two short lines: the pipe holds them, nobody reads it meanwhile.
    std::array<int, 2> ends{};
    if (pipe(ends.data()) != 0) {
        return false;
    }
    auto const [readSide, writeSide] = ends;
    int const saved = dup(STDERR_FILENO);
    bool const redirected = saved >= 0 && dup2(writeSide, STDERR_FILENO) >= 0;
    if (redirected) {
        builder.published(false);
        builder.published(true);
    }
    bool const restored = !redirected || dup2(saved, STDERR_FILENO) >= 0;
    close(saved);
    close(writeSide);
    std::string said;
    constexpr size_t chunkBytes = 4096;
    std::array<char, chunkBytes> chunk{};
    for (ssize_t got = 0; (got = read(readSide, chunk.data(), chunk.size())) > 0;) {
        said.append(chunk.data(), static_cast<size_t>(got));
    }
    close(readSide);
    return redirected && restored && said.contains("event=publish_failing") && said.contains("event=publishing");
}

// The thread `tid` sleeps in a write to our stderr.
auto writesToStderr(pid_t tid) -> bool // NOLINT(misc-include-cleaner): pid_t comes from <sys/types.h>.
{
    std::ifstream stat("/proc/self/task/" + std::to_string(tid) + "/stat");
    std::string line;
    std::getline(stat, line);
    auto const end = line.rfind(')');
    if (end == std::string::npos || end + 2 >= line.size() || line.at(end + 2) != 'S') {
        return false;
    }
    std::ifstream syscall("/proc/self/task/" + std::to_string(tid) + "/syscall");
    long number = -1;
    long descriptor = -1;
    return syscall >> number >> std::hex >> descriptor && number == SYS_write && descriptor == STDERR_FILENO;
}

// Builder::published tells our stderr that publishing began failing, or works
// again, under the lock every publish takes. With our stderr a full pipe that
// nobody reads, a publish that turns it to failing, and then one that turns
// it back, must each return: one found asleep writing to stderr cannot, as
// nothing reads the pipe until the test is done. A step count, not a clock,
// bounds each wait; the first that does not return ends the steps. Then the
// pipe is read, which lets everything go. The log writer runs, as the
// daemon's does from its start: until then each line is written by its
// caller (startLogWriter). No fatal signal comes here, so no crash grace.
auto aStalledStderrHoldsUpNoPublish() -> bool
{
    constexpr int steps = 1'000'000;
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    nixgrpc::startLogWriter(std::chrono::milliseconds{});
    nixgrpc::flushLog(); // what was logged before goes where stderr was
    int const ourStderr = fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0); // NOLINT(cppcoreguidelines-pro-type-vararg)
    std::array<int, 2> err{};
    if (ourStderr < 0 || pipe2(err.data(), O_CLOEXEC) != 0) {
        return false;
    }
    auto const [readSide, writeSide] = err;
    std::string const room(static_cast<size_t>(fcntl(writeSide, F_GETPIPE_SZ)), '\0'); // NOLINT(cppcoreguidelines-pro-type-vararg)
    // NOLINTNEXTLINE(misc-include-cleaner): ssize_t comes from <sys/types.h>.
    if (write(writeSide, room.data(), room.size()) != static_cast<ssize_t>(room.size()) || dup2(writeSide, STDERR_FILENO) < 0) {
        return false;
    }
    std::vector<std::thread> publishers;
    std::array<std::atomic<bool>, 2> returned{};
    bool allReturned = true;
    for (size_t i = 0; i < returned.size() && allReturned; i++) {
        std::atomic<pid_t> tid = 0;
        publishers.emplace_back([&, i] -> void {
            tid = gettid();
            builder.published(i == 1);
            returned.at(i) = true;
        });
        bool held = false;
        for (int step = 0; step < steps && !returned.at(i) && !held; step++) {
            held = tid != 0 && writesToStderr(tid);
            std::this_thread::yield();
        }
        allReturned = returned.at(i);
    }
    std::string said;
    std::thread reader([&] -> void {
        constexpr size_t chunkBytes = 4096;
        std::array<char, chunkBytes> chunk{};
        for (ssize_t got = 0; (got = read(readSide, chunk.data(), chunk.size())) > 0;) {
            said.append(chunk.data(), static_cast<size_t>(got));
        }
    });
    for (auto & publisher : publishers) {
        publisher.join();
    }
    nixgrpc::flushLog();
    dup2(ourStderr, STDERR_FILENO);
    close(writeSide);
    reader.join();
    close(readSide);
    close(ourStderr);
    if (!allReturned) {
        std::println(
            "a publish waited behind a stalled stderr write (returned {} {})", returned.at(0).load(), returned.at(1).load());
        return false;
    }
    if (!said.contains("event=publish_failing") || !said.contains("event=publishing")) {
        std::println("a change of publishing is missing from our stderr");
        return false;
    }
    return true;
}

constexpr auto past = std::chrono::seconds(61); // Builder's expectTimeout is 60 s

// Quiet: above (the probe tests'), the same builder and Dones in the batched form.

// A client that reached the builder for a drv and went away without building
// it (sent elsewhere, or to a successor that took the node over) left a
// claimed Expect nobody else ends. Once no call for it is in flight and
// expectTimeout has passed, it is given back; one with a call in flight
// stays.
auto quietClaimIsGivenBack() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    builder.onExpect(expectOf(1, "a.drv"));
    builder.onExpect(expectOf(2, "b.drv"));
    builder.claim("a.drv");
    builder.callEnded("a.drv"); // say NOT_FOUND: the client was to upload and retry
    builder.claim("b.drv");     // still in its call
    constexpr auto halfway = std::chrono::seconds(30);
    quiet.now += halfway;
    builder.tick();
    if (!quiet.dones.empty() || builder.holding() != 2) {
        return false;
    }
    quiet.now += past;
    builder.tick();
    if (quiet.dones.size() != 1 || quiet.dones.at(0).drv_path() != "a.drv" || quiet.dones.at(0).assign_id() != 1
        || quiet.dones.at(0).outcome() != Done::GIVEN_BACK || quiet.dones.at(0).reason() != Done::UNREACHABLE
        || builder.holding() != 1) {
        return false;
    }
    builder.callEnded("b.drv");
    quiet.now += past;
    builder.tick();
    return quiet.dones.size() == 2 && builder.holding() == 0;
}

// Draining keeps a claimed Expect while its client may still upload, and
// gives it back once that client has gone quiet, so the drain can end.
auto drainingGivesBackAQuietClaim() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    builder.onExpect(expectOf(1));
    builder.claim("a.drv");
    builder.callEnded("a.drv");
    builder.setUnavailable(Builder::Unavailable::stopping, true);
    builder.tick();
    if (!quiet.dones.empty() || builder.holding() != 1) {
        return false;
    }
    quiet.now += past;
    builder.tick();
    return quiet.dones.size() == 1 && quiet.dones.at(0).reason() == Done::DRAINING && builder.holding() == 0;
}

// A client claimed the drv (NOT_FOUND) and uploads its inputs to this builder
// (x-nix-drv, a Call) for longer than expectTimeout. The claim stays while
// the upload runs, and the end of the upload is the client's latest call:
// the next tick keeps the claim, and only expectTimeout after that does a
// quiet claim go.
auto uploadKeepsTheClaim() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    builder.onExpect(expectOf(1));
    builder.claim("a.drv");
    builder.callEnded("a.drv");
    {
        Builder::Call const upload(builder, "a.drv");
        quiet.now += past;
        builder.tick();
        if (!quiet.dones.empty() || builder.holding() != 1) {
            return false;
        }
    }
    quiet.now += std::chrono::milliseconds(1);
    builder.tick();
    if (!quiet.dones.empty() || builder.holding() != 1) {
        return false;
    }
    quiet.now += past;
    builder.tick();
    return quiet.dones.size() == 1 && builder.holding() == 0;
}

auto run() -> int
{
    if (!attacherTakes(nix::remote::Done::BUILT, {0, 0, otherSilent})) {
        std::println("FAIL a caller with other limits does not take the outputs a build made");
        return EXIT_FAILURE;
    }
    if (attacherTakes(nix::remote::Done::FAILED, {0, 0, otherSilent})) {
        std::println("FAIL a caller with other limits takes a failure it might not have had");
        return EXIT_FAILURE;
    }
    if (!attacherTakes(nix::remote::Done::FAILED, {0, 0, silent})) {
        std::println("FAIL a caller with the same limits does not take the build's failure");
        return EXIT_FAILURE;
    }
    if (attacherTakes(nix::remote::Done::BUILT, {0, 0, silent}, check)) {
        std::println("FAIL a caller asking for a build takes the result of a check");
        return EXIT_FAILURE;
    }
    if (attacherTakes(nix::remote::Done::BUILT, {check, 0, otherSilent}, check)) {
        std::println("FAIL a caller asking for a check with other limits takes another caller's check");
        return EXIT_FAILURE;
    }
    if (!tellsItsMachines()) {
        std::println("FAIL a builder does not tell the scheduler of its machines, once per change");
        return EXIT_FAILURE;
    }
    if (!slotCountChangeIsSentOnce()) {
        std::println("FAIL a changed slot count is not sent once with the drain state, or the Hello has the old one");
        return EXIT_FAILURE;
    }
    if (!aRevokeOnceUncalledEndsABuildNotRunning()) {
        std::println("FAIL a revoke once uncalled of a build not running does not revoke it at once");
        return EXIT_FAILURE;
    }
    if (!aRevokeOnceUncalledMarksARunningBuild()) {
        std::println("FAIL a revoke once uncalled of a running build does not only mark it");
        return EXIT_FAILURE;
    }
    if (!aRevokeOnceUncalledMarksAKeptBuild()) {
        std::println("FAIL a revoke once uncalled does not mark a kept build to end once uncalled");
        return EXIT_FAILURE;
    }
    if (!anAttachedCallKeepsARevokedBuildFromItsAdmission()) {
        std::println("FAIL an attached call does not keep a build revoked once uncalled from its admission");
        return EXIT_FAILURE;
    }
    if (!anEndUncalledIsMarked()) {
        std::println("FAIL a build ended uncalled after a revoke once uncalled is not marked so");
        return EXIT_FAILURE;
    }
    if (!revokedEndsCountOnce()) {
        std::println("FAIL a revoked build is not counted once as revoked");
        return EXIT_FAILURE;
    }
    if (!aBrokenCallEndsNoBuild()) {
        std::println("FAIL a broken call ends the build of a caller that does not cancel at the scheduler");
        return EXIT_FAILURE;
    }
    if (!aChangeOfPublishingIsLogged()) {
        std::println("FAIL a change of publishing is not in the builder's log");
        return EXIT_FAILURE;
    }
    if (!earlyCallWaits()) {
        std::println("FAIL a call that arrives before its assignment is not served once the assignment arrives");
        return EXIT_FAILURE;
    }
    if (!staleCallIsRefusedAtOnce()) {
        std::println("FAIL a call for an assignment that is over waits for it");
        return EXIT_FAILURE;
    }
    if (!claimedAssignmentIsKept()) {
        std::println("FAIL an assignment a client came for is given back as one nobody came for");
        return EXIT_FAILURE;
    }
    if (!greetsFirst()) {
        std::println("FAIL a worker that takes no builds from the start says so before its Hello");
        return EXIT_FAILURE;
    }
    if (!unclaimedBuiltHereIsFinished()) {
        std::println("FAIL a placement nobody claimed whose outputs the node has is not finished as built");
        return EXIT_FAILURE;
    }
    if (!aClaimDuringTheProbeKeepsIt()) {
        std::println("FAIL a claim made while the store is asked is ended as built");
        return EXIT_FAILURE;
    }
    if (!aPlacementDuringTheProbeIsFinishedAsItself()) {
        std::println("FAIL a placement made while the store is asked is not finished in its own name");
        return EXIT_FAILURE;
    }
    if (!aFailedAskEndsItsBatch()) {
        std::println("FAIL a batch asks on, or opens another connection, after a failed ask");
        return EXIT_FAILURE;
    }
    if (!aFailedAskOrSendKeepsThePlacement()) {
        std::println("FAIL a store that fails the question or a Done that does not go out loses the placement or the round");
        return EXIT_FAILURE;
    }
    if (!anUnclaimedPlacementNotBuiltHereIsGivenBack()) {
        std::println("FAIL a placement nobody claimed whose outputs the node lacks is not given back");
        return EXIT_FAILURE;
    }
    auto const silent = aStoreThatNeverAnswers();
    if (!silent.costsNoPlacement) {
        std::println("FAIL a store that never answers holds the tick, a placement or the builder");
        return EXIT_FAILURE;
    }
    if (silent.asks != 1) {
        std::println("FAIL a store that never answers is asked {} times over two ticks, not once", silent.asks);
        return EXIT_FAILURE;
    }
    if (!silent.askEnds) {
        std::println("FAIL an ask the store never answers is not ended with the give-back");
        return EXIT_FAILURE;
    }
    if (!quietClaimIsGivenBack()) {
        std::println("FAIL a claimed Expect whose client went quiet is not given back after expectTimeout");
        return EXIT_FAILURE;
    }
    if (!drainingGivesBackAQuietClaim()) {
        std::println("FAIL a draining builder does not give back a claim whose client went quiet");
        return EXIT_FAILURE;
    }
    if (!tellsFarm()) {
        std::println("FAIL a builder does not tell the scheduler of its farm");
        return EXIT_FAILURE;
    }
    if (!uploadKeepsTheClaim()) {
        std::println("FAIL an upload for a claimed drv does not keep its claim");
        return EXIT_FAILURE;
    }
    if (!aStalledStderrHoldsUpNoPublish()) {
        std::println("FAIL a stalled stderr holds up a publish");
        return EXIT_FAILURE;
    }
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    std::vector<bool> told;
    builder.setSend([&](const nix::remote::WorkerMsgs & msgs) -> bool {
        for (const auto & msg : msgs.msgs()) {
            if (msg.has_load()) {
                told.push_back(msg.load().draining());
            }
        }
        return true;
    });
    builder.greet();

    builder.setUnavailable(Builder::Unavailable::lowDisk, true);
    builder.setUnavailable(Builder::Unavailable::stopping, true);
    builder.setUnavailable(Builder::Unavailable::lowDisk, false);
    if (told != std::vector<bool>{true}) {
        std::println("FAIL a stopping worker takes builds again once its disk has room");
        return EXIT_FAILURE;
    }
    if (metrics.unavailableNow("low_disk") != 0 || metrics.unavailableNow("stopping") != 1
        || metrics.unavailableNow("local_daemon") != 0) {
        std::println("FAIL the metric does not show stopping as the only reason");
        return EXIT_FAILURE;
    }
    builder.setUnavailable(Builder::Unavailable::stopping, false);
    if (told != std::vector<bool>{true, false}) {
        std::println("FAIL a worker with no reason left does not take builds again");
        return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}

} // namespace

auto main() -> int
{
    try {
        return run();
    } catch (...) {
        return EXIT_FAILURE;
    }
}
