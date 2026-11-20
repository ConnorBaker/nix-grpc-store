// A worker can have more than one reason to take no builds. It tells the
// scheduler it takes builds again only when the last one is gone, and its
// metric shows which ones hold.

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <optional>
#include <print>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "builder.hh"
#include "metrics.hh"
#include "nix_remote.pb.h"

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
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        hellos.push_back(msg.has_hello());
        return true;
    });
    builder.setUnavailable(Builder::Unavailable::lowDisk, true);
    builder.greet();
    return hellos == std::vector<bool>{true, false};
}

constexpr std::chrono::seconds hung{20};
constexpr std::chrono::seconds atOnce{2}; // well below the wait for a late assignment
constexpr std::chrono::milliseconds headStart{100};

auto expectOf(uint64_t assignId, const std::string & drv = "a.drv") -> nix::remote::Expect
{
    nix::remote::Expect exp;
    exp.set_drv_path(drv);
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

// One tick of the clock past the builder's wait for a call.
constexpr auto unclaimedTooLong = Builder::expectTimeout + Clock::duration{1};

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
        builder.setSend([this](const nix::remote::WorkerMsg & msg) -> bool {
            if (msg.has_done()) {
                dones.push_back(msg.done());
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
    builder.checkBuiltWith([&](const std::string & drv) -> std::optional<std::vector<std::pair<std::string, uint64_t>>> {
        asked.push_back(drv);
        return std::vector<std::pair<std::string, uint64_t>>{{"/nix/store/" + drv + "-out", narSize}};
    });
    builder.onExpect(expectOf(1, "a.drv"));
    builder.onExpect(expectOf(2, "b.drv"));
    builder.claim("b.drv");
    builder.finishBuiltHere();
    // A client may still call: not asked yet.
    if (!quiet.dones.empty() || !asked.empty()) {
        return false;
    }
    quiet.now += unclaimedTooLong;
    builder.finishBuiltHere();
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
    builder.checkBuiltWith([&](const std::string & drv) -> std::optional<std::vector<std::pair<std::string, uint64_t>>> {
        builder.claim(drv);
        return std::vector<std::pair<std::string, uint64_t>>{{"/nix/store/" + drv + "-out", 1}};
    });
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    builder.finishBuiltHere();
    return quiet.dones.empty() && builder.holding() == 1;
}

// The drv is placed here again while the store is asked: the answer is for
// the placement asked about, and the newer one is finished in its own name.
auto aPlacementDuringTheProbeIsFinishedAsItself() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    bool placedAgain = false;
    builder.checkBuiltWith([&](const std::string & drv) -> std::optional<std::vector<std::pair<std::string, uint64_t>>> {
        if (!placedAgain) {
            placedAgain = true;
            builder.onExpect(expectOf(2, drv));
        }
        return std::vector<std::pair<std::string, uint64_t>>{{"/nix/store/" + drv + "-out", 1}};
    });
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    builder.finishBuiltHere();
    if (!quiet.dones.empty() || builder.holding() != 1) {
        return false;
    }
    quiet.now += unclaimedTooLong;
    builder.finishBuiltHere();
    return quiet.dones.size() == 1 && quiet.dones.at(0).assign_id() == 2 && builder.holding() == 0;
}

// The serve loop pets systemd's watchdog and ticks the builder: a tick must
// not wait on the node's nix-daemon, which may not answer. Only the probe
// thread (probeBuiltHere) asks the store, so the tick leaves a placement
// due to be asked to it, and gives back nothing first.
auto tickAsksTheStoreNothing() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    bool asked = false;
    builder.checkBuiltWith([&](const std::string &) -> std::optional<std::vector<std::pair<std::string, uint64_t>>> {
        asked = true;
        return std::nullopt;
    });
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    builder.tick();
    return !asked && builder.holding() == 1 && quiet.dones.empty();
}

// A placement nobody claimed for expectTimeout whose outputs the store does
// not have is given back, as the tick gives back every such placement on a
// builder that cannot ask.
auto anUnclaimedPlacementNotBuiltHereIsGivenBack() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    builder.checkBuiltWith([](const std::string &) -> std::optional<std::vector<std::pair<std::string, uint64_t>>> {
        return std::nullopt;
    });
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    builder.finishBuiltHere();
    return quiet.dones.size() == 1 && quiet.dones.at(0).drv_path() == "a.drv" && quiet.dones.at(0).assign_id() == 1
           && quiet.dones.at(0).outcome() == Done::GIVEN_BACK && quiet.dones.at(0).reason() == Done::UNREACHABLE
           && builder.holding() == 0;
}

// On the probe's thread an exception would end the process. A store that
// does not answer, or a Done that does not go out, costs that drv its turn
// only: no Done, the placement still held and asked about again next round,
// and the others settled meanwhile.
auto aFailedAskOrSendKeepsThePlacement() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    int asks = 0;
    builder.checkBuiltWith([&](const std::string & drv) -> std::optional<std::vector<std::pair<std::string, uint64_t>>> {
        if (asks++ == 0) {
            throw std::runtime_error("the nix-daemon hung up");
        }
        return std::vector<std::pair<std::string, uint64_t>>{{"/nix/store/" + drv + "-out", 1}};
    });
    auto const round = [&] -> bool {
        try {
            builder.finishBuiltHere();
            return true;
        } catch (...) {
            return false;
        }
    };
    builder.onExpect(expectOf(1, "a.drv"));
    builder.onExpect(expectOf(2, "b.drv"));
    quiet.now += unclaimedTooLong;
    if (!round() || quiet.dones.size() != 1 || builder.holding() != 1) {
        return false;
    }
    if (!round() || quiet.dones.size() != 2 || builder.holding() != 0) {
        return false;
    }
    bool sendFails = true;
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        if (msg.has_done()) {
            if (std::exchange(sendFails, false)) {
                throw std::runtime_error("the dispatcher threw");
            }
            quiet.dones.push_back(msg.done());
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

// The probe's own thread (probeBuiltHere) settles a due placement in its
// first round, then one due later after the next tick, and returns once
// asked to stop.
auto theProbeThreadSettlesAfterATickAndStops() -> bool
{
    Quiet quiet;
    auto & builder = quiet.builder;
    std::promise<void> first;
    std::promise<void> second;
    int dones = 0; // the probe's thread alone sends Dones here
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        if (msg.has_done()) {
            (++dones == 1 ? first : second).set_value();
        }
        return true;
    });
    builder.checkBuiltWith([](const std::string & drv) -> std::optional<std::vector<std::pair<std::string, uint64_t>>> {
        return std::vector<std::pair<std::string, uint64_t>>{{"/nix/store/" + drv + "-out", 1}};
    });
    builder.onExpect(expectOf(1, "a.drv"));
    quiet.now += unclaimedTooLong;
    std::jthread probe([&](const std::stop_token & stop) -> void { builder.probeBuiltHere(stop); });
    bool const firstDone = first.get_future().wait_for(hung) == std::future_status::ready;
    // The thread read the clock before that Done, and waits for a tick.
    builder.onExpect(expectOf(2, "b.drv"));
    quiet.now += unclaimedTooLong;
    builder.tick();
    bool const secondDone = firstDone && second.get_future().wait_for(hung) == std::future_status::ready;
    probe.request_stop();
    probe.join();
    return secondDone && builder.holding() == 0;
}

auto run() -> int
{
    if (!earlyCallWaits()) {
        std::println("FAIL a call that arrives before its assignment is not served once the assignment arrives");
        return EXIT_FAILURE;
    }
    if (!staleCallIsRefusedAtOnce()) {
        std::println("FAIL a call for an assignment that is over waits for it");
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
    if (!aFailedAskOrSendKeepsThePlacement()) {
        std::println("FAIL a store that does not answer or a Done that does not go out loses the placement or the round");
        return EXIT_FAILURE;
    }
    if (!tickAsksTheStoreNothing()) {
        std::println("FAIL a tick of the serve loop asks the node's store");
        return EXIT_FAILURE;
    }
    if (!anUnclaimedPlacementNotBuiltHereIsGivenBack()) {
        std::println("FAIL a placement nobody claimed whose outputs the node lacks is not given back");
        return EXIT_FAILURE;
    }
    if (!theProbeThreadSettlesAfterATickAndStops()) {
        std::println("FAIL the probe's thread does not settle a due placement, at once and after a tick");
        return EXIT_FAILURE;
    }
    nixgrpc::Metrics metrics{""};
    Builder builder({.advertise = "w:0", .systems = {"x86_64-linux"}, .features = {}, .maxJobs = 1}, metrics);
    std::vector<bool> told;
    builder.setSend([&](const nix::remote::WorkerMsg & msg) -> bool {
        if (msg.has_load()) {
            told.push_back(msg.load().draining());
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
