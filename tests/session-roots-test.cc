#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <sys/types.h>
#include <unistd.h>

#include <nix/store/globals.hh>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-open.hh>
#include <nix/util/error.hh>
#include <nix/util/ref.hh>

#include "session-roots.hh"

using nixgrpc::SessionRoots;
using Hold = SessionRoots::Hold;

namespace {

// A worker that keeps two sessions. Each hold is a second after the one
// before it.
struct Worker
{
    size_t opened = 0;
    bool gone = false;    // the next connection has no nix-daemon behind it
    bool refused = false; // connections cannot be opened
    std::function<void()> opening; // runs as a connection opens
    SessionRoots::Clock::time_point now = SessionRoots::Clock::now();
    static constexpr size_t cap = 2;
    SessionRoots roots{[this] -> nix::ref<nix::Store> { return open(); }, SessionRoots::defaultTtl, cap};

    auto open() -> nix::ref<nix::Store>
    {
        ++opened;
        if (opening) {
            opening();
        }
        if (refused) {
            throw nix::Error("cannot connect to socket at 'test'");
        }
        // A store without a garbage collector: its temp roots are no-ops.
        return nix::openStore(std::exchange(gone, false) ? "unix:///dev/null/gone" : "dummy://");
    }

    void hold(std::string_view session, Hold why)
    {
        now += std::chrono::seconds(1);
        roots.hold(session, {nix::StorePath("00000000000000000000000000000000-x")}, why, now);
    }

    // Holding a session that is still held opens no connection.
    auto stillHolds(std::string_view session) -> bool
    {
        auto const before = opened;
        hold(session, Hold::queried);
        return opened == before;
    }
};

// What `body` writes to stderr, through a pipe: a few log lines fit in
// its buffer.
auto stderrOf(const std::function<void()> & body) -> std::string
{
    std::array<int, 2> fds{};
    if (::pipe(fds.data()) != 0) {
        throw std::runtime_error("pipe");
    }
    (void)std::fflush(stderr);
    int const saved = ::dup(STDERR_FILENO);
    (void)::dup2(std::get<1>(fds), STDERR_FILENO);
    (void)::close(std::get<1>(fds));
    body();
    (void)std::fflush(stderr);
    (void)::dup2(saved, STDERR_FILENO); // closes the pipe's last write end
    (void)::close(saved);
    std::string out;
    constexpr size_t chunk = 4096;
    std::array<char, chunk> buf{};
    for (ssize_t got = 0; (got = ::read(std::get<0>(fds), buf.data(), buf.size())) > 0;) {
        out.append(buf.data(), static_cast<size_t>(got));
    }
    (void)::close(std::get<0>(fds));
    return out;
}

void aHoldWithoutPathsOpensNoSession()
{
    Worker worker;
    // A query that found nothing present.
    worker.roots.hold("session", {}, Hold::queried);
    assert(worker.roots.size() == 0);
    worker.hold("session", Hold::queried);
    assert(worker.roots.size() == 1);
}

void askersLeaveAKeeper()
{
    Worker worker;
    // A client's plan asks, then it uploads.
    worker.hold("build", Hold::queried);
    worker.hold("build", Hold::kept);
    worker.hold("ask-1", Hold::queried);
    worker.hold("ask-2", Hold::queried);
    assert(worker.stillHolds("build"));
}

// A hundred sessions that only query evict only sessions that only queried,
// the oldest first, and the cap holds.
void askersEvictOnlyAskersOldestFirst()
{
    constexpr int queries = 100;
    Worker worker;
    worker.hold("build", Hold::queried);
    worker.hold("build", Hold::kept);
    for (int i = 0; i < queries; ++i) {
        worker.hold("query-" + std::to_string(i), Hold::queried);
    }
    assert(worker.roots.holdersEvicted() == 0);
    assert(worker.roots.size() == Worker::cap);
    assert(worker.stillHolds("build"));
    assert(worker.stillHolds("query-" + std::to_string(queries - 1)));
    // Last: a hold of a session that went opens it anew.
    assert(!worker.stillHolds("query-0"));
}

// Only queried so far: as evictable as any other query-only session.
void aSessionThatOnlyQueriedGoesByAge()
{
    Worker worker;
    worker.hold("planning", Hold::queried);
    worker.hold("q1", Hold::queried);
    worker.hold("q2", Hold::queried);
    assert(!worker.stillHolds("planning"));
}

void theLeastRecentlyUsedKeeperGoes()
{
    Worker worker;
    worker.hold("upload", Hold::kept);
    worker.hold("build", Hold::kept);
    worker.hold("other", Hold::kept);
    assert(worker.stillHolds("build"));
}

void aLaterQueryLeavesAKeeperOne()
{
    Worker worker;
    worker.hold("build", Hold::kept);
    worker.hold("build", Hold::queried);
    worker.hold("ask-1", Hold::queried);
    worker.hold("ask-2", Hold::queried);
    assert(worker.stillHolds("build"));
}

void aReopenedSessionIsWhatItsHoldSays()
{
    Worker worker;
    worker.gone = true;
    worker.hold("build", Hold::kept);
    worker.gone = true;
    worker.hold("ask-1", Hold::queried);
    worker.hold("ask-2", Hold::queried);
    assert(worker.stillHolds("build"));
}

// Among sessions that all keep paths, the least recently used goes, loudly.
void anEvictedKeeperIsCountedAndLogged()
{
    Worker worker;
    worker.hold("a", Hold::kept);
    worker.hold("b", Hold::kept);
    auto const logged = stderrOf([&] -> void { worker.hold("c", Hold::kept); });
    assert(logged.contains("event=session_evicted session=a"));
    assert(worker.roots.holdersEvicted() == 1);
}

// Every session keeps paths: a new query-only one evicts the least
// recently used of them, loudly.
void aQueryEvictingAKeeperIsCountedAndLogged()
{
    Worker worker;
    worker.hold("a", Hold::kept);
    worker.hold("b", Hold::kept);
    auto const logged = stderrOf([&] -> void { worker.hold("q", Hold::queried); });
    assert(worker.roots.holdersEvicted() == 1);
    assert(logged.contains("event=session_evicted session=a"));
}

// All slots held by keepers, and the next session's connection cannot be
// opened: the hold fails and no session is evicted for it.
void aSessionThatCannotOpenEvictsNone()
{
    Worker worker;
    worker.hold("a", Hold::kept);
    worker.hold("b", Hold::kept);
    worker.refused = true;
    bool threw = false;
    auto const logged = stderrOf([&] -> void {
        try {
            worker.hold("q", Hold::queried);
        } catch (nix::Error &) {
            threw = true;
        }
    });
    worker.refused = false;
    assert(threw);
    assert(worker.stillHolds("a") && worker.stillHolds("b"));
    assert(worker.roots.holdersEvicted() == 0 && !logged.contains("session_evicted"));
}

// Two first holds of one session at once: the one whose connection opened
// second finds the session the other just added and evicts nothing. The
// other's hold is nested in the first's open here, so the order is fixed.
void aSessionOpenedMeanwhileEvictsNone()
{
    Worker worker;
    worker.hold("a", Hold::kept);
    bool nested = false;
    worker.opening = [&] -> void {
        if (!std::exchange(nested, true)) {
            worker.hold("s", Hold::kept);
        }
    };
    worker.hold("s", Hold::kept);
    worker.opening = nullptr;
    assert(nested);
    assert(worker.roots.holdersEvicted() == 0);
    assert(worker.stillHolds("a") && worker.stillHolds("s"));
}

} // namespace

auto main() -> int
try {
    nix::initLibStore();
    aHoldWithoutPathsOpensNoSession();
    askersLeaveAKeeper();
    askersEvictOnlyAskersOldestFirst();
    aSessionThatOnlyQueriedGoesByAge();
    theLeastRecentlyUsedKeeperGoes();
    aLaterQueryLeavesAKeeperOne();
    aReopenedSessionIsWhatItsHoldSays();
    anEvictedKeeperIsCountedAndLogged();
    aQueryEvictingAKeeperIsCountedAndLogged();
    // Before the next: with the connection opened under the lock, its
    // nested hold would wait on that lock forever.
    aSessionThatCannotOpenEvictsNone();
    aSessionOpenedMeanwhileEvictsNone();
    return 0;
} catch (...) {
    return 1;
}
