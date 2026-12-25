// A session's paths are GC roots while it lives, also across a restart, and
// stop being roots once it ended. Against a local store in a temporary
// directory, collected by Nix's own GC. At the cap, sessions go in eviction
// order (Hold), against a store without a GC.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <sys/stat.h> // NOLINT(misc-include-cleaner): which header has S_IRWXU differs per platform.

#include <nix/store/content-address.hh>
#include <nix/store/gc-store.hh>
#include <nix/store/globals.hh>
#include <nix/store/path.hh>
#include <nix/store/pathlocks.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-cast.hh>
#include <nix/store/store-open.hh>
#include <nix/util/error.hh>
#include <nix/util/file-content-address.hh>
#include <nix/util/file-descriptor.hh>
#include <nix/util/file-system.hh>
#include <nix/util/ref.hh>
#include <nix/util/serialise.hh>
#include <nix/util/unix-domain-socket.hh>

#include "idle.hh"
#include "session-roots.hh"

namespace {

using nixgrpc::SessionRoots;
using Hold = SessionRoots::Hold;
constexpr auto ttl = SessionRoots::defaultTtl;

struct Fixture
{
    std::filesystem::path dir;
    std::string uri;
    nix::ref<nix::Store> store;

    [[nodiscard]] auto gcSocket() const -> std::filesystem::path
    {
        return dir / "root" / "nix" / "var" / "nix" / "gc-socket" / "socket";
    }

    // A store per call: the temp roots of `add` end with it.
    [[nodiscard]] auto open() const -> SessionRoots::Open
    {
        return [uri = uri] -> nix::ref<nix::Store> { return nix::openStore(uri); };
    }

    [[nodiscard]] auto add(std::string_view name) const -> nix::StorePath
    {
        nix::StringSource text(name);
        return open()()->addToStoreFromDump(
            text, name, nix::FileSerialisationMethod::Flat, nix::ContentAddressMethod::Raw::Text);
    }

    void collect() const
    {
        nix::GCResults results;
        nix::require<nix::GcStore>(*store).collectGarbage(nix::GCOptions{}, results);
    }

    [[nodiscard]] auto kept(const nix::StorePath & path) const -> bool { return store->isValidPath(path); }
};

void aHeldPathSurvivesTheGc(const Fixture & fixture)
{
    auto const held = fixture.add("held");
    auto const unheld = fixture.add("unheld");
    SessionRoots roots(fixture.open(), fixture.dir / "held");
    roots.hold("session", {held}, Hold::queried);
    fixture.collect();
    assert(fixture.kept(held));
    assert(!fixture.kept(unheld));
}

// Plays a GC that has already read its roots: it holds the GC lock and takes
// new roots on its socket, as nix's collectGarbage does. The store is a chroot
// one (?root=): that socket is in its own state directory, which the sandbox
// policy names too, not in NIX_STATE_DIR's.
void aRunningGcIsToldOfAHeldPath(const Fixture & fixture)
{
    auto const path = fixture.add("running");
    auto const state = fixture.dir / "root" / "nix" / "var" / "nix";
    assert(SessionRoots::gcSocketOf(fixture.uri) == state / "gc-socket" / "socket");
    auto const gcLock = nix::openLockFile(state / "gc.lock", true);
    bool const running = nix::lockFile(gcLock.get(), nix::ltWrite, false);
    assert(running);
    auto const socket = state / "gc-socket" / "socket";
    std::filesystem::create_directories(socket.parent_path());
    std::filesystem::remove(socket);
    // NOLINTNEXTLINE(misc-include-cleaner)
    auto server = nix::createUnixDomainSocket(socket, S_IRWXU);
    std::string told;
    std::thread collector([&told, listener = server.get()] -> void {
        nix::AutoCloseFD const client(::accept(listener, nullptr, nullptr));
        if (!client) {
            return;
        }
        nix::FdSource source(client.get());
        try {
            told = source.readLine();
            nix::writeFull(client.get(), "1");
        } catch (const nix::Error &) {
            return;
        }
    });
    SessionRoots roots(fixture.open(), fixture.dir / "running");
    roots.hold("session", {path}, Hold::queried);
    // Linux wakes the accept on shutdown, macOS on close.
    ::shutdown(server.get(), SHUT_RDWR);
    server.close();
    collector.join();
    std::filesystem::remove(socket);
    assert(told == fixture.store->printStorePath(path));
}

void anExpiredOrEvictedSessionsPathsAreCollected(const Fixture & fixture)
{
    auto const now = SessionRoots::Clock::now();
    auto const expired = fixture.add("expired");
    auto const evicted = fixture.add("evicted");
    auto const live = fixture.add("live");
    SessionRoots roots(fixture.open(), fixture.dir / "ended", ttl, 1, now);
    roots.hold("expired", {expired}, Hold::queried, now);
    auto const ended = roots.expire(now + ttl);
    assert(ended == 1);
    roots.hold("evicted", {evicted}, Hold::queried, now + ttl);
    roots.hold("live", {live}, Hold::queried, now + ttl);
    fixture.collect();
    assert(!fixture.kept(expired));
    assert(!fixture.kept(evicted));
    assert(fixture.kept(live));
}

void aRestartKeepsLiveSessionsAndEndsExpiredOnes(const Fixture & fixture)
{
    auto const live = fixture.add("restart-live");
    auto const expired = fixture.add("restart-expired");
    auto const dir = fixture.dir / "restart";
    {
        SessionRoots first(fixture.open(), dir);
        first.hold("expired", {expired}, Hold::queried);
    }
    for (const auto & entry : std::filesystem::directory_iterator(dir)) {
        std::filesystem::last_write_time(entry.path(), SessionRoots::WallClock::now() - ttl);
    }
    {
        SessionRoots second(fixture.open(), dir);
        second.hold("live", {live}, Hold::queried);
    }
    SessionRoots third(fixture.open(), dir);
    fixture.collect();
    assert(fixture.kept(live));
    assert(!fixture.kept(expired));
    assert(third.size() == 1);
}

// Session directories whose files cannot be removed, or that cannot even be
// opened (EACCES: no hold can lock one either), neither throw nor stop the
// others from expiring, and their roots end with them: each is moved out of
// the way first, under mutex_, and its files are removed outside it; the
// next start removes what is left. Root could remove them anyway.
void anUnremovableSessionDoesNotStopExpiry(const Fixture & fixture)
{
    if (::geteuid() == 0) {
        return;
    }
    auto const now = SessionRoots::Clock::now();
    auto const stuck = fixture.add("stuck");
    auto const closed = fixture.add("closed");
    auto const ended = fixture.add("ended");
    auto const dir = fixture.dir / "stuck";
    SessionRoots roots(fixture.open(), dir, ttl, SessionRoots::defaultCap, now);
    roots.hold("stuck", {stuck}, Hold::queried, now);
    roots.hold("closed", {closed}, Hold::queried, now);
    roots.hold("ended", {ended}, Hold::queried, now);
    std::filesystem::permissions(
        dir / SessionRoots::nameOf("stuck"), std::filesystem::perms::owner_write, std::filesystem::perm_options::remove);
    std::filesystem::permissions(dir / SessionRoots::nameOf("closed"), std::filesystem::perms::none);
    bool threw = false;
    size_t count = 0;
    try {
        count = roots.expire(now + ttl);
    } catch (const std::filesystem::filesystem_error &) {
        threw = true;
    }
    assert(!threw);
    assert(count == 3);
    fixture.collect();
    assert(!fixture.kept(stuck));
    assert(!fixture.kept(closed));
    assert(!fixture.kept(ended));
    // Their files stay, moved away; the next start removes them.
    size_t left = 0;
    for (const auto & entry : std::filesystem::directory_iterator(dir)) {
        assert(entry.path().filename().string().starts_with('.'));
        std::filesystem::permissions(entry.path(), std::filesystem::perms::owner_all);
        ++left;
    }
    assert(left == 2);
    SessionRoots const next(fixture.open(), dir);
    assert(std::filesystem::is_empty(dir));
}

// A session's directory that cannot be searched (EACCES) is adopted at
// startup, not a failed start, and goes at its expiry. Root could search it.
void anUnsearchableSessionIsAdopted(const Fixture & fixture)
{
    if (::geteuid() == 0) {
        return;
    }
    auto const now = SessionRoots::Clock::now();
    auto const dir = fixture.dir / "unsearchable";
    auto const closed = dir / SessionRoots::nameOf("closed");
    std::filesystem::create_directories(closed);
    std::filesystem::permissions(closed, std::filesystem::perms::none);
    bool threw = false;
    try {
        SessionRoots roots(fixture.open(), dir, ttl, SessionRoots::defaultCap, now);
        assert(roots.size() == 1);
        assert(roots.expire(now + ttl) == 1);
    } catch (const std::filesystem::filesystem_error &) {
        threw = true;
    }
    for (const auto & entry : std::filesystem::directory_iterator(dir)) {
        std::filesystem::permissions(entry.path(), std::filesystem::perms::owner_all);
    }
    assert(!threw);
}

// A file where a session's directory would be: no hold can lock it, so it
// goes, as an expired session does.
void aSessionThatIsNoDirectoryGoes(const Fixture & fixture)
{
    auto const dir = fixture.dir / "not-a-directory";
    std::filesystem::create_directories(dir);
    auto const file = dir / SessionRoots::nameOf("file");
    std::ofstream{file}.put('x');
    std::filesystem::last_write_time(file, SessionRoots::WallClock::now() - 2 * ttl);
    SessionRoots const roots(fixture.open(), dir);
    assert(!std::filesystem::exists(file));
    assert(std::filesystem::is_empty(dir));
}

// A daemon with a live session does not idle out: only it expires the roots.
void aLiveSessionKeepsTheDaemonUp(const Fixture & fixture)
{
    auto const now = SessionRoots::Clock::now();
    auto const none = std::chrono::seconds(0);
    nixgrpc::IdleTracker const idle;
    SessionRoots roots(fixture.open(), fixture.dir / "idle", ttl, SessionRoots::defaultCap, now);
    assert(nixgrpc::idleExit(idle, roots.size(), none));
    roots.hold("session", {fixture.add("idle")}, Hold::queried, now);
    assert(!nixgrpc::idleExit(idle, roots.size(), none));
    roots.expire(now + ttl);
    assert(nixgrpc::idleExit(idle, roots.size(), none));
}

// The cap holds from the start: what an earlier run left beyond it goes,
// least recently used first.
void aRestartEvictsDownToTheCap(const Fixture & fixture)
{
    constexpr int sessions = 4; // the cap, 2, plus 2
    auto const dir = fixture.dir / "cap";
    std::vector<nix::StorePath> paths;
    {
        SessionRoots first(fixture.open(), dir);
        for (int i = 0; i < sessions; ++i) {
            auto const session = "cap-" + std::to_string(i);
            paths.push_back(fixture.add(session));
            first.hold(session, {paths.back()}, Hold::queried);
            std::filesystem::last_write_time(
                dir / SessionRoots::nameOf(session), SessionRoots::WallClock::now() - std::chrono::minutes(sessions - i));
        }
    }
    SessionRoots after(fixture.open(), dir, ttl, 2);
    assert(after.size() == 2);
    fixture.collect();
    assert(!fixture.kept(paths.at(0)));
    assert(!fixture.kept(paths.at(1)));
    assert(fixture.kept(paths.at(2)));
    assert(fixture.kept(paths.at(3)));
}

// However often the daemon restarts, a session ends one ttl after its last hold.
void aSessionsAgeSurvivesRestarts(const Fixture & fixture)
{
    auto const path = fixture.add("restarts");
    auto const dir = fixture.dir / "restarts";
    auto const wall = SessionRoots::WallClock::now();
    {
        SessionRoots first(fixture.open(), dir);
        first.hold("session", {path}, Hold::queried);
    }
    for (auto const later : {ttl / 3, 2 * ttl / 3}) {
        SessionRoots const next(fixture.open(), dir, ttl, SessionRoots::defaultCap, SessionRoots::Clock::now(), wall + later);
        fixture.collect();
        assert(fixture.kept(path));
    }
    auto const now = SessionRoots::Clock::now();
    SessionRoots last(fixture.open(), dir, ttl, SessionRoots::defaultCap, now, wall + (2 * ttl / 3));
    auto const ended = last.expire(now + (ttl / 3) + std::chrono::seconds(1));
    assert(ended == 1);
    fixture.collect();
    assert(!fixture.kept(path));
}

// Whether a flock on the inode `ino` is waited for (Linux's /proc/locks marks
// a waiter with "->").
auto flockWaited(ino_t ino) -> bool
{
    std::ifstream locks("/proc/locks");
    auto const inode = ":" + std::to_string(ino) + " ";
    for (std::string line; std::getline(locks, line);) {
        if (line.contains("->") && line.contains("FLOCK") && line.contains(inode)) {
            return true;
        }
    }
    return false;
}

// Two generations share the directory (takeover.hh). The older one's hold is
// under way, holding the session directory's lock shared, when the
// successor's expiry comes to the session: the removal leaves the session and
// its roots, and does not wait for the hold, which would stall every hold of
// the successor's behind mutex_.
void aRemovalSkipsAnOlderGenerationsHold(const Fixture & fixture)
{
#ifdef __linux__
    auto const path = fixture.add("older-hold");
    auto const dir = fixture.dir / "older";
    auto const now = SessionRoots::Clock::now();
    {
        SessionRoots older(fixture.open(), dir);
        older.hold("session", {path}, Hold::queried);
    }
    SessionRoots successor(fixture.open(), dir, ttl, SessionRoots::defaultCap, now);
    auto const session = dir / SessionRoots::nameOf("session");
    // The older generation's hold, under way.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg,bugprone-signed-bitwise): C API takes int flags.
    nix::AutoCloseFD const held(::open(session.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    assert(held);
    int const locked = ::flock(held.get(), LOCK_SH);
    assert(locked == 0);
    struct stat info{};
    int const statted = ::fstat(held.get(), &info);
    assert(statted == 0);
    std::atomic<bool> done = false;
    size_t ended = 0;
    std::thread expiry([&] -> void {
        ended = successor.expire(now + ttl);
        done = true;
    });
    // Until the removal waits for the lock, or ran past it.
    while (!done && !flockWaited(info.st_ino)) {
        std::this_thread::yield();
    }
    bool const waited = !done;
    // The hold ends: its mtime, then the lock. Without the lock the removal
    // came first, and the directory is gone.
    std::error_code gone; // NOLINT(misc-include-cleaner): <filesystem> declares the overload that takes it.
    std::filesystem::last_write_time(session, SessionRoots::WallClock::now(), gone);
    static_cast<void>(::flock(held.get(), LOCK_UN));
    expiry.join();
    assert(!waited);
    fixture.collect();
    assert(fixture.kept(path));
    assert(ended == 0);
#else
    static_cast<void>(fixture);
#endif
}

// A session whose hold is under way is neither evicted nor expired: the hold
// is about to say its paths are roots. Here the hold waits for a running GC's
// answer, its link made and registered and its directory locked, while a new
// session comes in at the cap (1) and expiry runs past the TTL. The new
// session comes in over the cap, and the next new one evicts back down to it.
// The hold's lock keeps the session here as much as its count does: the count
// alone covers the moment between hold() adding the session and that lock,
// which no test stops in without a seam.
void aLockedHoldKeepsItsSession(const Fixture & fixture)
{
#ifdef __linux__
    auto const path = fixture.add("under-way");
    auto const dir = fixture.dir / "under-way";
    auto const now = SessionRoots::Clock::now();
    auto const socket = fixture.gcSocket();
    std::filesystem::create_directories(socket.parent_path());
    std::filesystem::remove(socket);
    // NOLINTNEXTLINE(misc-include-cleaner)
    auto server = nix::createUnixDomainSocket(socket, S_IRWXU);
    SessionRoots roots(fixture.open(), dir, ttl, 1, now);
    std::thread holder([&] -> void { roots.hold("under-way", {path}, Hold::queried, now); });
    nix::AutoCloseFD const told(::accept(server.get(), nullptr, nullptr));
    assert(told);
    nix::FdSource source(told.get());
    static_cast<void>(source.readLine());
    // Every later hold is answered at once.
    std::thread collector([listener = server.get()] -> void {
        for (;;) {
            nix::AutoCloseFD const client(::accept(listener, nullptr, nullptr));
            if (!client) {
                return;
            }
            nix::FdSource lines(client.get());
            try {
                for (;;) {
                    static_cast<void>(lines.readLine());
                    nix::writeFull(client.get(), "1");
                }
            } catch (const nix::Error &) {
                continue;
            }
        }
    });
    struct stat info{};
    int const statted = ::stat((dir / SessionRoots::nameOf("under-way")).c_str(), &info);
    assert(statted == 0);
    std::atomic<bool> done = false;
    size_t over = 0;
    size_t ended = 0;
    std::thread other([&] -> void {
        roots.hold("other", {fixture.add("under-way-other")}, Hold::queried, now + (ttl / 2));
        over = roots.size();
        ended = roots.expire(now + ttl);
        done = true;
    });
    // Until both are done, or a removal waits for the hold's lock.
    while (!done && !flockWaited(info.st_ino)) {
        std::this_thread::yield();
    }
    nix::writeFull(told.get(), "1");
    holder.join();
    other.join();
    ::shutdown(server.get(), SHUT_RDWR);
    server.close();
    collector.join();
    std::filesystem::remove(socket);
    fixture.collect();
    assert(fixture.kept(path));
    assert(over == 2 && ended == 0);
    roots.hold("next", {fixture.add("under-way-next")}, Hold::queried, now + ttl);
    assert(roots.size() == 1);
#else
    static_cast<void>(fixture);
#endif
}

// A store without a garbage collector: its roots are no-ops.
auto dummy() -> nix::ref<nix::Store>
{
    return nix::openStore("dummy://");
}

// A worker that keeps two sessions in `dir`. Each hold is a second after the
// one before it.
struct Worker
{
    std::filesystem::path dir;
    bool refused = false;          // the store cannot be opened
    std::function<void()> opening; // runs as the store opens
    SessionRoots::Clock::time_point now = SessionRoots::Clock::now();
    static constexpr size_t cap = 2;
    SessionRoots roots{[this] -> nix::ref<nix::Store> { return open(); }, dir, ttl, cap, now};

    [[nodiscard]] auto open() const -> nix::ref<nix::Store>
    {
        if (opening) {
            opening();
        }
        if (refused) {
            throw nix::Error("cannot connect to socket at 'test'");
        }
        return dummy();
    }

    void hold(std::string_view session, Hold why)
    {
        now += std::chrono::seconds(1);
        roots.hold(session, {nix::StorePath("00000000000000000000000000000000-x")}, why, now);
    }

    // Whether the session still has its directory. Held again either way.
    auto stillHolds(std::string_view session) -> bool
    {
        bool const held = std::filesystem::is_directory(dir / SessionRoots::nameOf(session));
        hold(session, Hold::queried);
        return held;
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

// A hold without paths neither opens nor refreshes a session.
void aHoldWithoutPathsOpensNoSession(const Fixture & fixture)
{
    Worker worker{.dir = fixture.dir / "pathless"};
    // A query that found nothing present.
    worker.roots.hold("session", {}, Hold::queried);
    assert(worker.roots.size() == 0);
    worker.hold("session", Hold::queried);
    assert(worker.roots.size() == 1);
}

void askersLeaveAKeeper(const Fixture & fixture)
{
    Worker worker{.dir = fixture.dir / "askers"};
    // A client's plan asks, then it uploads.
    worker.hold("build", Hold::queried);
    worker.hold("build", Hold::kept);
    worker.hold("ask-1", Hold::queried);
    worker.hold("ask-2", Hold::queried);
    assert(worker.stillHolds("build"));
}

// A hundred sessions that only query evict only sessions that only queried,
// the oldest first, and the cap holds.
void askersEvictOnlyAskersOldestFirst(const Fixture & fixture)
{
    constexpr int queries = 100;
    Worker worker{.dir = fixture.dir / "hundred"};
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
void aSessionThatOnlyQueriedGoesByAge(const Fixture & fixture)
{
    Worker worker{.dir = fixture.dir / "planning"};
    worker.hold("planning", Hold::queried);
    worker.hold("q1", Hold::queried);
    worker.hold("q2", Hold::queried);
    assert(!worker.stillHolds("planning"));
}

void theLeastRecentlyUsedKeeperGoes(const Fixture & fixture)
{
    Worker worker{.dir = fixture.dir / "keepers"};
    worker.hold("upload", Hold::kept);
    worker.hold("build", Hold::kept);
    worker.hold("other", Hold::kept);
    assert(worker.stillHolds("build"));
}

void aLaterQueryLeavesAKeeperOne(const Fixture & fixture)
{
    Worker worker{.dir = fixture.dir / "later"};
    worker.hold("build", Hold::kept);
    worker.hold("build", Hold::queried);
    worker.hold("ask-1", Hold::queried);
    worker.hold("ask-2", Hold::queried);
    assert(worker.stillHolds("build"));
}

// What a session held for outlives a restart, for eviction on a hold and at
// startup: a session that only queried goes before an older one that held a
// build.
void aRestartKeepsWhatASessionHeldFor(const Fixture & fixture)
{
    auto const dir = fixture.dir / "restart-keeps";
    // The build's session is the least recently used.
    auto const age = [&dir](const std::string & older, const std::string & newer) -> void {
        auto const wall = SessionRoots::WallClock::now();
        std::filesystem::last_write_time(dir / SessionRoots::nameOf(older), wall - std::chrono::minutes(2));
        std::filesystem::last_write_time(dir / SessionRoots::nameOf(newer), wall - std::chrono::minutes(1));
    };
    {
        Worker worker{.dir = dir};
        worker.hold("build", Hold::kept);
        worker.hold("ask-1", Hold::queried);
    }
    age("build", "ask-1");
    {
        Worker worker{.dir = dir};
        worker.hold("ask-2", Hold::queried);
        assert(worker.stillHolds("build"));
    }
    age("build", "ask-2");
    SessionRoots const after(dummy, dir, ttl, 1);
    assert(std::filesystem::is_directory(dir / SessionRoots::nameOf("build")));
}

// Among sessions that all keep paths, the least recently used goes, loudly.
void anEvictedKeeperIsCountedAndLogged(const Fixture & fixture)
{
    Worker worker{.dir = fixture.dir / "logged"};
    worker.hold("a", Hold::kept);
    worker.hold("b", Hold::kept);
    auto const logged = stderrOf([&] -> void { worker.hold("c", Hold::kept); });
    assert(logged.contains("event=session_evicted session=" + SessionRoots::nameOf("a")));
    assert(worker.roots.holdersEvicted() == 1);
}

// Every session keeps paths: a new query-only one evicts the least
// recently used of them, loudly.
void aQueryEvictingAKeeperIsCountedAndLogged(const Fixture & fixture)
{
    Worker worker{.dir = fixture.dir / "query-logged"};
    worker.hold("a", Hold::kept);
    worker.hold("b", Hold::kept);
    auto const logged = stderrOf([&] -> void { worker.hold("q", Hold::queried); });
    assert(worker.roots.holdersEvicted() == 1);
    assert(logged.contains("event=session_evicted session=" + SessionRoots::nameOf("a")));
}

// All slots held by keepers, and the next session's store cannot be
// opened: the hold fails and no session is evicted for it.
void aSessionThatCannotOpenEvictsNone(const Fixture & fixture)
{
    Worker worker{.dir = fixture.dir / "refused"};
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

// Out of file descriptors, a keeper's directory cannot be opened for its
// lock: it is kept, said so, and neither counted nor logged as evicted, and
// it goes once descriptors are back. The hold that needed the slot fails, as
// it cannot open its own directory either.
void aSessionThatCannotBeLockedIsKept(const Fixture & fixture)
{
    Worker worker{.dir = fixture.dir / "no-files"};
    worker.hold("a", Hold::kept);
    worker.hold("b", Hold::kept);
    bool threw = false;
    auto const logged = stderrOf([&] -> void {
        rlimit files{};
        int const got = ::getrlimit(RLIMIT_NOFILE, &files);
        assert(got == 0);
        // The lowest free descriptor: from it on, every open fails (EMFILE).
        int const lowest = ::dup(STDERR_FILENO);
        assert(lowest >= 0);
        (void)::close(lowest);
        rlimit squeezed = files;
        squeezed.rlim_cur = static_cast<rlim_t>(lowest);
        int const set = ::setrlimit(RLIMIT_NOFILE, &squeezed);
        assert(set == 0);
        try {
            worker.hold("c", Hold::kept);
        } catch (nix::Error &) {
            threw = true;
        }
        int const restored = ::setrlimit(RLIMIT_NOFILE, &files);
        assert(restored == 0);
    });
    assert(threw);
    assert(logged.contains("event=session_roots_remove_failed path=") && logged.contains("/" + SessionRoots::nameOf("a") + " error="));
    assert(!logged.contains("session_evicted"));
    assert(worker.roots.holdersEvicted() == 0);
    auto const oldest = worker.dir / SessionRoots::nameOf("a");
    assert(std::filesystem::is_directory(oldest));
    assert(std::filesystem::is_directory(worker.dir / SessionRoots::nameOf("b")));
    // Descriptors back, the next new session evicts it.
    worker.hold("d", Hold::kept);
    assert(!std::filesystem::exists(oldest));
    assert(worker.roots.holdersEvicted() > 0);
}

// Two first holds of one session at once: the one whose store opened
// second finds the session the other just added and evicts nothing. The
// other's hold is nested in the first's open here, so the order is fixed.
void aSessionOpenedMeanwhileEvictsNone(const Fixture & fixture)
{
    Worker worker{.dir = fixture.dir / "meanwhile"};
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

// A live session whose directory went behind the daemon's back ends at the
// next expiry, and no longer keeps the daemon up.
void aRemovedSessionEndsAtTheNextExpiry(const Fixture & fixture)
{
    auto const now = SessionRoots::Clock::now();
    auto const dir = fixture.dir / "removed";
    SessionRoots roots(fixture.open(), dir, ttl, SessionRoots::defaultCap, now);
    roots.hold("removed", {fixture.add("removed")}, Hold::queried, now);
    roots.hold("live", {fixture.add("removed-live")}, Hold::queried, now);
    std::filesystem::remove_all(dir / SessionRoots::nameOf("removed"));
    assert(roots.expire(now) == 1);
    assert(roots.size() == 1);
}

// Holding what a session holds already makes no file: on a disk without
// free inodes, it still succeeds. Nix registers an indirect root by a new
// symlink renamed over the old, so a registration made again shows as a new
// inode of its gcroots/auto entry.
void aRepeatedHoldMakesNoNewFile(const Fixture & fixture)
{
    auto const path = fixture.add("repeated");
    auto const dir = fixture.dir / "repeated";
    SessionRoots roots(fixture.open(), dir);
    roots.hold("repeated", {path}, Hold::kept);
    auto const autoDir = fixture.dir / "root" / "nix" / "var" / "nix" / "gcroots" / "auto";
    auto const session = dir / SessionRoots::nameOf("repeated");
    auto const files = [&] -> std::vector<std::pair<std::string, ino_t>> {
        std::vector<std::pair<std::string, ino_t>> found;
        for (const auto & where : {autoDir, session}) {
            for (const auto & entry : std::filesystem::directory_iterator(where)) {
                struct stat info{};
                int const status = ::lstat(entry.path().c_str(), &info);
                assert(status == 0);
                found.emplace_back(entry.path().string(), info.st_ino);
            }
        }
        std::ranges::sort(found);
        return found;
    };
    auto const before = files();
    roots.hold("repeated", {path}, Hold::kept);
    assert(files() == before);
}

// Without a writable state directory the daemon still starts: a hold fails
// until the directory can be made, then holds. Root could write anyway.
void aMissingStateDirectoryFailsOnlyHolds(const Fixture & fixture)
{
    if (::geteuid() == 0) {
        return;
    }
    auto const path = fixture.add("unwritable");
    auto const parent = fixture.dir / "unwritable";
    std::filesystem::create_directory(parent);
    std::filesystem::permissions(parent, std::filesystem::perms::owner_write, std::filesystem::perm_options::remove);
    SessionRoots roots(fixture.open(), parent / "sessions");
    bool threw = false;
    try {
        roots.hold("session", {path}, Hold::queried);
    } catch (const std::filesystem::filesystem_error &) {
        threw = true;
    }
    std::filesystem::permissions(parent, std::filesystem::perms::owner_write, std::filesystem::perm_options::add);
    assert(threw);
    roots.hold("session", {path}, Hold::queried);
    fixture.collect();
    assert(fixture.kept(path));
}

// A session another generation held after this one adopted it is not ended
// at what was its expiry here: its directory's mtime says it was held since.
void aSessionHeldElsewhereSinceStays(const Fixture & fixture)
{
    auto const now = SessionRoots::Clock::now();
    auto const path = fixture.add("held-elsewhere");
    auto const dir = fixture.dir / "held-elsewhere";
    SessionRoots older(fixture.open(), dir, ttl, SessionRoots::defaultCap, now);
    older.hold("session", {path}, Hold::queried, now);
    SessionRoots newer(fixture.open(), dir, ttl, SessionRoots::defaultCap, now);
    older.hold("session", {path}, Hold::queried, now);
    assert(newer.expire(now + ttl) == 0);
    assert(newer.size() == 1);
    fixture.collect();
    assert(fixture.kept(path));
}

// A dangling symlink where a session's directory would be goes, as an
// expired session does, and does not stop that session's holds.
void aDanglingSessionLinkGoes(const Fixture & fixture)
{
    auto const dir = fixture.dir / "dangling";
    std::filesystem::create_directories(dir);
    auto const link = dir / SessionRoots::nameOf("session");
    std::filesystem::create_symlink(dir / "nowhere", link);
    SessionRoots roots(fixture.open(), dir);
    assert(!std::filesystem::is_symlink(link));
    auto const path = fixture.add("dangling");
    roots.hold("session", {path}, Hold::queried);
    fixture.collect();
    assert(fixture.kept(path));
}

// A first hold that fails before its session has a directory (here a file is
// in the way) opens no session.
void aFailedFirstHoldOpensNoSession(const Fixture & fixture)
{
    auto const dir = fixture.dir / "failed-first";
    SessionRoots roots(fixture.open(), dir);
    std::ofstream{dir / SessionRoots::nameOf("session")}.put('x');
    bool threw = false;
    try {
        roots.hold("session", {fixture.add("failed-first")}, Hold::kept);
    } catch (const std::exception &) {
        threw = true;
    }
    assert(threw);
    assert(roots.size() == 0);
}

// An ended session's directory is moved to a name of this pid; one an earlier
// run with the same pid left there is passed over, and the session still ends.
void aMovedAwayNameInUseIsPassedOver(const Fixture & fixture)
{
    auto const now = SessionRoots::Clock::now();
    auto const path = fixture.add("reused-pid");
    auto const dir = fixture.dir / "reused-pid";
    SessionRoots roots(fixture.open(), dir, ttl, SessionRoots::defaultCap, now);
    roots.hold("session", {path}, Hold::queried, now);
    auto const name = SessionRoots::nameOf("session");
    std::filesystem::create_directories(dir / ("." + name + "." + std::to_string(::getpid()) + ".0") / "left");
    assert(roots.expire(now + ttl) == 1);
    assert(!std::filesystem::exists(dir / name));
    fixture.collect();
    assert(!fixture.kept(path));
}

auto run() -> int
{
    nix::initLibStore();
    std::filesystem::path const dir = nix::createTempDir(std::filesystem::temp_directory_path(), "session-roots-test");
    nix::AutoDelete const cleanup(dir);
    auto const uri = "local?root=" + (dir / "root").string();
    Fixture const fixture{.dir = dir, .uri = uri, .store = nix::openStore(uri)};
    aHeldPathSurvivesTheGc(fixture);
    aRunningGcIsToldOfAHeldPath(fixture);
    anExpiredOrEvictedSessionsPathsAreCollected(fixture);
    aSessionsAgeSurvivesRestarts(fixture);
    aRestartKeepsLiveSessionsAndEndsExpiredOnes(fixture);
    aRestartEvictsDownToTheCap(fixture);
    anUnremovableSessionDoesNotStopExpiry(fixture);
    aSessionThatIsNoDirectoryGoes(fixture);
    anUnsearchableSessionIsAdopted(fixture);
    aLiveSessionKeepsTheDaemonUp(fixture);
    aRemovalSkipsAnOlderGenerationsHold(fixture);
    aLockedHoldKeepsItsSession(fixture);
    aHoldWithoutPathsOpensNoSession(fixture);
    askersLeaveAKeeper(fixture);
    askersEvictOnlyAskersOldestFirst(fixture);
    aSessionThatOnlyQueriedGoesByAge(fixture);
    theLeastRecentlyUsedKeeperGoes(fixture);
    aLaterQueryLeavesAKeeperOne(fixture);
    aRestartKeepsWhatASessionHeldFor(fixture);
    anEvictedKeeperIsCountedAndLogged(fixture);
    aQueryEvictingAKeeperIsCountedAndLogged(fixture);
    // Before the next: with the store opened under the lock, its nested
    // hold would wait on that lock forever.
    aSessionThatCannotOpenEvictsNone(fixture);
    aSessionThatCannotBeLockedIsKept(fixture);
    aSessionOpenedMeanwhileEvictsNone(fixture);
    aRemovedSessionEndsAtTheNextExpiry(fixture);
    aRepeatedHoldMakesNoNewFile(fixture);
    aMissingStateDirectoryFailsOnlyHolds(fixture);
    aMovedAwayNameInUseIsPassedOver(fixture);
    aFailedFirstHoldOpensNoSession(fixture);
    aDanglingSessionLinkGoes(fixture);
    aSessionHeldElsewhereSinceStays(fixture);
    return EXIT_SUCCESS;
}

} // namespace

auto main() -> int
{
    try {
        return run();
    } catch (const std::exception & err) {
        static_cast<void>(std::fputs(err.what(), stderr));
        return EXIT_FAILURE;
    } catch (...) {
        return EXIT_FAILURE;
    }
}
