// A worker can have more than one reason to take no builds. It tells the
// scheduler it takes builds again only when the last one is gone, and its
// metric shows which ones hold.

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <print>
#include <string>
#include <thread>
#include <vector>

#include "builder.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"
#include "scheduler.hh"

namespace {

using nixgrpc::Builder;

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

constexpr std::chrono::seconds hung{20};
constexpr std::chrono::seconds atOnce{2}; // well below the wait for a late assignment
constexpr std::chrono::milliseconds headStart{100};

auto expectOf(uint64_t assignId) -> nix::remote::Expect
{
    nix::remote::Expect exp;
    exp.set_drv_path("a.drv");
    exp.set_assign_id(assignId);
    return exp;
}

// The scheduler tells the worker and the client at the same time, on two
// streams. The client's call may be the first to arrive.
auto earlyCallWaits() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    auto call = std::async(std::launch::async, [&] -> bool { return builder.claim("a.drv", 2); });
    std::this_thread::sleep_for(headStart);
    builder.onExpect(expectOf(2));
    return call.wait_for(hung) == std::future_status::ready && call.get();
}

// The worker read a later assignment already, so this one is not on its way.
auto staleCallIsRefusedAtOnce() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(2));
    auto call = std::async(std::launch::async, [&] -> bool { return builder.claim("b.drv", 1); });
    return call.wait_for(atOnce) == std::future_status::ready && !call.get();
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
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        sent.push_back(msg);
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

constexpr std::chrono::seconds unclaimedTooLong{61}; // an assignment nobody came for is given back after 60 s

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
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        if (msg.has_done()) {
            givenBack.push_back(msg.done().drv_path());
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
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        sent.push_back(msg);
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
    const auto & said = sent.at(0).hello().machines().machines();
    return said.size() == 1 && said.Get(0).jobs() == 1 && said.Get(0).systems().at("x86_64-linux").features().Get(0) == "kvm"
           && sent.at(1).load().has_machines() && sent.at(1).load().machines().machines().empty()
           && !sent.at(2).load().has_machines() && !sent.at(3).hello().has_machines() && builder.machineCount() == 1
           && sent.back().load().machines().machines().size() == 1 && sent.back().load().draining();
}

// A build ends when its last call is gone, unless a caller that cancels at
// the scheduler came for it: then only the scheduler ends it.
auto aBrokenCallEndsOnlyABuildNoCallerKeeps() -> bool
{
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    builder.onExpect(expectOf(1));
    auto const plain = builder.admit("a.drv");
    if (!plain) {
        return false;
    }
    auto & shared = *plain->shared;
    bool const ends = shared.uncalled(true) && !shared.uncalled(false);
    shared.attached++;
    bool const waitedFor = !shared.uncalled(true);
    shared.attached--;
    auto const keeper = builder.admit("a.drv", true);
    return ends && waitedFor && keeper && keeper->attach && !shared.uncalled(true);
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
    if (!aBrokenCallEndsOnlyABuildNoCallerKeeps()) {
        std::println("FAIL a broken call does not end exactly the builds no caller keeps");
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
