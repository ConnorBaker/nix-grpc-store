#pragma once
// GC roots per client session (x-nix-session), kept until `ttl` after the
// session's last hold. A held path is a symlink in the session's directory
// that the nix-daemon knows as an indirect root, so no connection stays open
// per session and a restart keeps the roots. The directory's mtime is the
// last hold, so a session's age survives restarts too.

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <iterator>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>
#include <nix/store/indirect-root-store.hh>
#include <nix/store/local-fs-store.hh>
#include <nix/store/path.hh>
#include <nix/store/store-api.hh>
#include <nix/store/store-open.hh>
#include <nix/store/store-reference.hh>
#include <nix/util/error.hh> // NOLINT(misc-include-cleaner): which header has SysError differs per Nix version.
#include <nix/util/file-descriptor.hh>
#include <nix/util/hash.hh>
#include <nix/util/ref.hh>
#include <nix/util/serialise.hh>
#include <nix/util/unix-domain-socket.hh>

#include "logfmt.hh"

namespace nixgrpc {

class SessionRoots
{
public:
    using Clock = std::chrono::steady_clock;
    using WallClock = std::chrono::file_clock;
    // The store to register roots with: the shared pool.
    using Open = std::function<nix::ref<nix::Store>()>;

    static constexpr std::chrono::seconds defaultTtl{3600};
    static constexpr size_t defaultCap = 256;

    // What a hold is for. A session that only held what queries answered
    // present is evicted before one that held an upload or a build; one
    // that held an upload or a build goes only when no other is left.
    // A session that held an upload or a build stays one that does, also
    // across restarts: a marker file in its directory says so.
    enum class Hold : uint8_t { queried, kept };

    // Where the GC of a store with this config takes new roots while it runs:
    // in its state directory, which a chroot store (?root=) has of its own.
    static auto gcSocketOf(const nix::LocalFSStoreConfig & config) -> std::filesystem::path
    {
        return std::filesystem::path(config.stateDir.get()) / "gc-socket" / "socket";
    }

    // The same for the store `uri` names, unopened; none for a store elsewhere.
    static auto gcSocketOf(const std::string & uri) -> std::optional<std::filesystem::path>
    {
        auto const config = nix::resolveStoreConfig(nix::StoreReference::parse(uri));
        if (auto const * const local = dynamic_cast<const nix::LocalFSStoreConfig *>(&*config)) {
            return gcSocketOf(*local);
        }
        return std::nullopt;
    }

    // The directory of `session`: client-chosen, so not a file name as it is.
    static auto nameOf(std::string_view session) -> std::string
    {
        return nix::hashString(nix::HashAlgorithm::SHA256, session).to_string(nix::HashFormat::Nix32, false);
    }

    // `dir` as the nix-daemon spells a link in it: it registers the absPath
    // of a link (nix daemon.cc AddIndirectRoot), without '//', '.' or '..',
    // and the entry's name is that string's hash.
    static auto normalOf(const std::filesystem::path & dir) -> std::filesystem::path
    {
        auto normal = std::filesystem::absolute(dir).lexically_normal();
        return normal.has_filename() ? normal : normal.parent_path();
    }

    // Takes over the sessions an earlier run left in `dir`, at the age their
    // directory's mtime gives, ends those past `ttl` and evicts down to `cap`,
    // in eviction order. A wall clock that went
    // back counts as no time passed; one that jumped ahead while we were down
    // ends sessions early.
    // NOLINTBEGIN(bugprone-easily-swappable-parameters): named at every call.
    SessionRoots(
        Open open,
        const std::filesystem::path & dir,
        std::chrono::seconds ttl = defaultTtl,
        size_t cap = defaultCap,
        Clock::time_point now = Clock::now(),
        WallClock::time_point wallNow = WallClock::now())
        // NOLINTEND(bugprone-easily-swappable-parameters)
        : open_(std::move(open))
        , dir_(normalOf(dir))
        , ttl_(ttl)
        , cap_(cap)
    {
        // A daemon that holds nothing (a scheduler, a read-only proxy) needs
        // no writable `dir`: a hold makes it, and fails while it cannot.
        std::error_code made;
        std::filesystem::create_directories(dir_, made);
        if (made) {
            logLine(LogLevel::info, {{"event", "session_roots_unusable"}, {"path", dir_.string()}, {"error", made.message()}});
        }
        try {
            if (dynamic_cast<nix::IndirectRootStore *>(open_().get_ptr().get()) == nullptr) {
                logLine(
                    LogLevel::info,
                    {{"event", "session_roots_unusable"}, {"error", "the store takes no indirect roots (not on this machine?)"}});
            }
        } catch (nix::Error & err) {
            // It fails its first call too; that is where it matters.
            logLine(LogLevel::info, {{"event", "session_roots_unusable"}, {"error", err.what()}});
        }
        {
            absl::MutexLock const lock(mutex_);
            adoptLocked(now, wallNow);
        }
        removeDoomed();
    }

    // Returns once every path is a root, for a GC that starts later and for one
    // that is running, on a store of this machine. Not for a GC that deleted a
    // path before this hold, between the caller's validity check and the hold.
    // Also refreshes the session. No-op without a session or without paths.
    void hold(
        std::string_view session,
        const std::vector<nix::StorePath> & paths,
        Hold why,
        Clock::time_point now = Clock::now())
    {
        if (session.empty() || paths.empty()) {
            return;
        }
        auto const name = nameOf(session);
        std::shared_ptr<nix::Store> const store = open_().get_ptr();
        auto const stamp = WallClock::now();
        {
            absl::MutexLock const lock(mutex_);
            auto found = held_.find(name);
            if (found == held_.end()) {
                // Handing over, the successor evicts (takeover.hh). A session
                // whose hold is under way is not evicted (evictOldest): with
                // only such sessions left, this one comes in over the cap,
                // and the next new session evicts back down to it.
                while (held_.size() >= cap_ && !handingOver_) {
                    if (!evictOldest(now, stamp)) {
                        logLine(
                            LogLevel::info,
                            {{"event", "sessions_over_cap"}, {"sessions", std::to_string(held_.size() + 1)}});
                        break;
                    }
                }
                found = held_.emplace(name, Held{.last = now}).first;
            }
            found->second.last = now;
            found->second.seen = stamp;
            found->second.keeps = found->second.keeps || why == Hold::kept;
            ++found->second.holding;
        }
        // Not under mutex_, which a removal holds as it takes this lock.
        auto const dir = dir_ / name;
        std::optional<WallClock::time_point> seen;
        auto const done = [&](bool failed) -> void {
            absl::MutexLock const lock(mutex_);
            if (auto const found = held_.find(name); found != held_.end() && seen && found->second.seen == stamp) {
                found->second.seen = *seen;
            }
            endHold(name, failed);
        };
        try {
            // In the try: the count above is undone however this ends.
            removeDoomed();
            auto const locked = lockForHold(dir);
            auto const links = link(dir, paths, why, *store);
            std::filesystem::last_write_time(dir, stamp);
            seen = std::filesystem::last_write_time(dir); // as the filesystem keeps it
            registerLinks(links, paths, *store);
        } catch (...) {
            done(true);
            throw;
        }
        done(false);
    }

    // A running GC read the indirect roots when it started (nix 7dc6d7f2
    // gc.cc:544-551, "the set of permanent roots cannot increase now"), but
    // keeps every root sent to its socket for the whole run (:505). We speak
    // its clients' protocol (:131-140: a line per path, '1' back) without
    // their probe of the GC lock (:103-107), which we cannot open: gc.lock is
    // root's, mode 0600 (pathlocks.cc:20). The probe is not needed: a GC takes
    // its lock (:410), binds this socket (:420) and only then reads the roots
    // (:544-551), and hold() registers the indirect roots before connecting.
    // So a GC whose socket is missing or refuses us has not read the roots
    // yet and will see ours. A socket left by a crashed GC refuses the
    // connection too (ECONNREFUSED) and counts as no GC; the next GC unlinks
    // it before binding (unix-domain-socket.cc:186). A GC that hangs up is
    // done. A GC that starts and finishes before this hold can still collect
    // the path; that race is older than this code.
    static void tellRunningGc(const std::vector<nix::StorePath> & paths, const nix::LocalFSStore & store)
    {
        sockaddr_un addr{};
        addr.sun_family = AF_UNIX;
        auto const socket = gcSocketOf(store.config).string();
        if (socket.size() >= sizeof(addr.sun_path)) {
            throw nix::Error("GC socket path '%s' is too long", socket);
        }
        std::ranges::copy(socket, std::begin(addr.sun_path));
        nix::AutoCloseFD const conn = nix::createUnixDomainSocket();
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): sockaddr API.
        if (::connect(conn.get(), reinterpret_cast<const sockaddr *>(&addr), sizeof(addr)) != 0) {
            if (errno == ENOENT || errno == ECONNREFUSED) {
                return; // no GC running
            }
            throw nix::SysError("connecting to the GC at '%s'", socket);
        }
        try {
            for (const auto & path : paths) {
                nix::writeFull(conn.get(), store.printStorePath(path) + "\n", false);
                std::array<char, 1> ack{};
                nix::readFull(conn.get(), ack.data(), ack.size());
            }
        } catch (nix::EndOfFile &) {
            return; // the GC ended
        } catch (nix::SysError & err) {
            if (err.errNo != EPIPE && err.errNo != ECONNRESET) {
                throw;
            }
        }
    }

    // None while handing over: the successor expires (takeover.hh).
    auto expire(Clock::time_point now = Clock::now(), WallClock::time_point wallNow = WallClock::now()) -> size_t
    {
        size_t ended = 0;
        {
            absl::MutexLock const lock(mutex_);
            ended = handingOver_ ? 0 : expireLocked(now, wallNow);
        }
        removeDoomed();
        return ended;
    }

    // takeover.hh. A successor serves from `dir` too: from now on it alone
    // expires and evicts. Undone if the takeover failed, adopting what the
    // successor held meanwhile.
    void handOver(bool handing, Clock::time_point now = Clock::now(), WallClock::time_point wallNow = WallClock::now())
    {
        {
            absl::MutexLock const lock(mutex_);
            handingOver_ = handing;
            if (!handing) {
                adoptLocked(now, wallNow);
            }
        }
        removeDoomed();
    }

    // The older generations exited: take over the sessions they left, as at
    // startup.
    void adopt(Clock::time_point now = Clock::now(), WallClock::time_point wallNow = WallClock::now())
    {
        {
            absl::MutexLock const lock(mutex_);
            adoptLocked(now, wallNow);
        }
        removeDoomed();
    }

    // Sessions evicted although they held uploads or outputs.
    [[nodiscard]] auto holdersEvicted() -> size_t
    {
        absl::MutexLock const lock(mutex_);
        return holdersEvicted_;
    }

    [[nodiscard]] auto size() -> size_t
    {
        absl::MutexLock const lock(mutex_);
        return held_.size();
    }

private:
    struct Held
    {
        Clock::time_point last;
        // The directory's mtime as we last wrote or read it: another one
        // means another generation held the session since (takeover.hh).
        WallClock::time_point seen;
        bool keeps = false; // held an upload or a build, not only what queries answered
        unsigned holding = 0; // holds under way: while any is, neither evicted nor expired
    };

    // Not a store path's name, which starts with its hash and a dash.
    static constexpr std::string_view keepsMarker = "keeps";

    // `opened`'s flock, waiting for it; signals do not end the wait.
    static void flockWaiting(int opened, int operation, const std::filesystem::path & dir)
    {
        while (::flock(opened, operation) != 0) {
            if (errno != EINTR) {
                throw nix::SysError("locking '%s'", dir.string());
            }
        }
    }

    // A hold of `name` ended. A session whose holds all failed before making
    // its directory holds nothing: it takes no place under the cap and does
    // not keep the daemon up.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) void endHold(const std::string & name, bool failed)
    {
        // Neither eviction nor expiry erases a session while a hold is under
        // way, so this hold's count is there.
        auto const found = held_.find(name);
        if (found == held_.end() || found->second.holding == 0) {
            nix::unreachable();
        }
        --found->second.holding;
        std::error_code unknown;
        if (failed && found->second.holding == 0 && !std::filesystem::is_directory(dir_ / name, unknown) && !unknown) {
            held_.erase(found);
        }
    }

    // A session's directory, created if need be and locked shared, so that no
    // removal (exclusive) runs while a hold links and registers in it. The
    // lock is on the directory that is there once we have it: one a removal
    // moved away meanwhile is made again.
    static auto lockForHold(const std::filesystem::path & dir) -> nix::AutoCloseFD
    {
        for (;;) {
            std::filesystem::create_directories(dir);
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg,bugprone-signed-bitwise): C API takes int flags.
            nix::AutoCloseFD locked(::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
            if (!locked) {
                if (errno == ENOENT) {
                    continue;
                }
                throw nix::SysError("opening '%s'", dir.string());
            }
            flockWaiting(locked.get(), LOCK_SH, dir);
            struct stat opened{};
            struct stat named{};
            if (::fstat(locked.get(), &opened) == 0 && ::stat(dir.c_str(), &named) == 0
                && opened.st_dev == named.st_dev && opened.st_ino == named.st_ino) {
                return locked;
            }
        }
    }

    // The links of `paths` in `dir`, and the marker of a hold that keeps.
    static auto link(
        const std::filesystem::path & dir, const std::vector<nix::StorePath> & paths, Hold why, const nix::Store & store)
        -> std::vector<std::filesystem::path>
    {
        if (why == Hold::kept) {
            auto const marker = dir / keepsMarker;
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg,bugprone-signed-bitwise): C API takes int flags.
            nix::AutoCloseFD const file(::open(marker.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, S_IRUSR | S_IWUSR));
            if (!file) {
                throw nix::SysError("creating '%s'", marker.string());
            }
        }
        std::vector<std::filesystem::path> links;
        for (const auto & path : paths) {
            auto link = dir / path.to_string();
            std::error_code error;
            std::filesystem::create_symlink(store.printStorePath(path), link, error);
            if (error && error != std::errc::file_exists) {
                throw std::filesystem::filesystem_error("linking a session root", link, error);
            }
            links.push_back(std::move(link));
        }
        return links;
    }

    static void registerLinks(
        const std::vector<std::filesystem::path> & links, const std::vector<nix::StorePath> & paths, nix::Store & store)
    {
        // A store elsewhere (ssh-ng) cannot see our links: nothing is held there.
        auto * const roots = dynamic_cast<nix::IndirectRootStore *>(&store);
        if (roots == nullptr) {
            return;
        }
        // Unless registered already: each registration makes a new symlink
        // and renames it over the old (nix indirect-root-store.cc makeSymlink),
        // so it needs a free inode even then. A link whose registration
        // failed, or whose entry names another link, is registered again.
        // The nix-daemon's GC drops the registration once the link is gone.
        for (const auto & link : links) {
            if (!registered(link, *roots)) {
                registerLink(link, *roots);
            }
        }
        tellRunningGc(paths, *roots);
    }

    // The gcroots/auto entry for `link` in the state directory of `store`
    // (nix gc.cc addIndirectRoot).
    [[nodiscard]] static auto entryOf(const std::filesystem::path & link, const nix::LocalFSStore & store)
        -> std::filesystem::path
    {
        auto const hash = nix::hashString(nix::HashAlgorithm::SHA1, link.string());
        return std::filesystem::path(store.config.stateDir.get()) / "gcroots" / "auto"
               / hash.to_string(nix::HashFormat::Nix32, false);
    }

    // Registers `link` with the nix-daemon, which puts the entry in its own
    // state directory. The GC socket and registered() take that directory
    // from the store's config: an entry not there went to another, whose
    // running GC is not told, so the hold fails. A findRoots (a GC,
    // --print-roots) that found the link missing before we made it may
    // unlink the new entry once: registering again finds it then.
    static void registerLink(const std::filesystem::path & link, nix::IndirectRootStore & roots)
    {
        auto const entry = entryOf(link, roots);
        // Not looked for (unsearchable, say) is no answer: the hold fails.
        auto const there = [&] -> bool {
            std::error_code error;
            auto const type = std::filesystem::symlink_status(entry, error).type();
            if (type == std::filesystem::file_type::not_found) {
                return false;
            }
            if (error) {
                throw nix::Error(
                    "cannot look for the nix-daemon's registration of '%s' at '%s': %s",
                    link.string(),
                    entry.string(),
                    error.message());
            }
            return true;
        };
        roots.addIndirectRoot(link);
        if (!there()) {
            roots.addIndirectRoot(link);
        }
        if (!there()) {
            throw nix::Error(
                "the nix-daemon's registration of '%s' is not at '%s': the store's state directory (?state=) is "
                "not the nix-daemon's, or this process does not see it (another mount namespace)",
                link.string(),
                entry.string());
        }
    }

    // Whether that entry names `link`. Not safe against a findRoots that
    // found the entry's link missing (the session's directory moved away)
    // and unlinks the entry after this finds it naming the new link: that
    // link is then no root until held again. Registering anyway has the same
    // window, as nix renames a new entry over the old; only a link name of
    // its own for each directory of a session would close it.
    [[nodiscard]] static auto registered(const std::filesystem::path & link, const nix::LocalFSStore & store) -> bool
    {
        std::error_code error;
        auto const target = std::filesystem::read_symlink(entryOf(link, store), error);
        return !error && target == link;
    }

    // How long ago `mtime` was, at most `ttl`.
    [[nodiscard]] auto ageAt(WallClock::time_point mtime, WallClock::time_point wallNow) const -> WallClock::duration
    {
        return std::clamp<WallClock::duration>(wallNow - mtime, {}, ttl_);
    }

    // Another generation held the session at `mtime`.
    void refresh(Held & held, WallClock::time_point mtime, Clock::time_point now, WallClock::time_point wallNow) const
    {
        held.last = std::max(held.last, now - std::chrono::duration_cast<Clock::duration>(ageAt(mtime, wallNow)));
        held.seen = mtime;
    }

    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) void adoptLocked(Clock::time_point now, WallClock::time_point wallNow)
    {
        std::error_code missing;
        for (const auto & entry : std::filesystem::directory_iterator(dir_, missing)) {
            // Moved away by a removal (remove()) whose run ended before it
            // removed it.
            if (entry.path().filename().string().starts_with('.')) {
                doomed_.push_back(entry.path());
                continue;
            }
            std::error_code error;
            auto const mtime = std::filesystem::last_write_time(entry.path(), error);
            // Gone or unreadable: expired.
            auto const age = error ? WallClock::duration(ttl_) : ageAt(mtime, wallNow);
            auto const last = now - std::chrono::duration_cast<Clock::duration>(age);
            auto const [found, added] =
                held_.try_emplace(entry.path().filename().string(), Held{.last = last, .seen = mtime});
            if (!added) {
                found->second.last = std::max(found->second.last, last);
                found->second.seen = mtime;
            }
            // One we cannot search keeps nothing we know of; no hold can lock
            // it either, so it goes as remove() finds it.
            std::error_code unsearchable;
            found->second.keeps =
                found->second.keeps || std::filesystem::exists(entry.path() / keepsMarker, unsearchable);
        }
        if (handingOver_) {
            return;
        }
        expireLocked(now, wallNow);
        // Over the cap while holds are under way: the next new session evicts.
        while (held_.size() > cap_) {
            if (!evictOldest(now, wallNow)) {
                break;
            }
        }
    }

    // The least recently used, of those that only queried if there are any.
    // One that another generation held meanwhile is looked at again. None
    // whose hold is under way: that hold is about to say its paths are
    // roots; nor one that remove() keeps. False if every session is such.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) auto evictOldest(Clock::time_point now, WallClock::time_point wallNow) -> bool
    {
        std::vector<std::string> kept;
        for (;;) {
            auto oldest = held_.end();
            for (auto it = held_.begin(); it != held_.end(); ++it) {
                if (it->second.holding == 0 && std::ranges::find(kept, it->first) == kept.end()
                    && (oldest == held_.end()
                        || std::pair(it->second.keeps, it->second.last)
                               < std::pair(oldest->second.keeps, oldest->second.last))) {
                    oldest = it;
                }
            }
            if (oldest == held_.end()) {
                return false;
            }
            auto const removal = remove(oldest->first, oldest->second.seen);
            if (removal.what == Removal::touched) {
                refresh(oldest->second, removal.mtime, now, wallNow);
                continue;
            }
            if (removal.what == Removal::kept) {
                kept.push_back(oldest->first);
                continue;
            }
            if (oldest->second.keeps) {
                ++holdersEvicted_;
                // Its uploads and outputs are no longer held: as many sessions
                // as the cap all held some within the expiry.
                logLine(
                    LogLevel::info,
                    {{"event", "session_evicted"}, {"session", oldest->first}, {"held", "uploads_or_outputs"}});
            }
            held_.erase(oldest);
            return true;
        }
    }

    struct Removal
    {
        enum class What : uint8_t {
            removed, // its links are roots no more
            kept, // its links stay roots; looked at again later
            touched, // another generation held it since, at `mtime`
        };
        using enum What;
        What what = removed;
        WallClock::time_point mtime;
        std::string error; // why it is kept, if an error keeps it: logged
    };

    // Moves `name`'s directory out of the way under its exclusive lock: its
    // links stop being roots at once, and a hold of the session makes a new
    // one (lockForHold). Its files go in removeDoomed(), outside mutex_. Not
    // if another generation's hold has the lock (it is under way) or held it
    // since `seen` (its mtime, read under the lock). A directory that cannot
    // be locked for a while (EMFILE, ENFILE, ENOMEM) is kept; one that cannot
    // be opened as a directory otherwise is no hold's and goes unlocked.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) auto remove(const std::string & name, WallClock::time_point seen) -> Removal
    {
        auto removal = tryRemove(name, seen);
        if (!removal.error.empty()) {
            logLine(
                LogLevel::info,
                {{"event", "session_roots_remove_failed"}, {"path", (dir_ / name).string()}, {"error", removal.error}});
        }
        return removal;
    }

    // remove(), but for the log line of a session an error keeps.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) auto tryRemove(const std::string & name, WallClock::time_point seen) -> Removal
    {
        auto const dir = dir_ / name;
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg,bugprone-signed-bitwise): C API takes int flags.
        nix::AutoCloseFD const locked(::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
        if (!locked) {
            int const err = errno;
            // Gone; or a dangling symlink, which goes as one that is no
            // directory does; or a directory another generation's hold made
            // since, which only a removal that locked it may move: that one
            // is looked at again.
            struct stat named{};
            if (err == ENOENT && ::lstat(dir.c_str(), &named) != 0) {
                return {.what = Removal::removed};
            }
            if (err == ENOENT && S_ISDIR(named.st_mode)) {
                return {.what = Removal::kept};
            }
            if (err == EMFILE || err == ENFILE || err == ENOMEM) {
                return {.what = Removal::kept, .error = std::system_category().message(err)};
            }
        } else if (auto stays = lockedToGo(locked.get(), dir, seen)) {
            return std::move(*stays);
        }
        return moveAway(dir, name);
    }

    // Locks `locked`, the directory `dir` named when opened, for its removal:
    // none if it may go. Not if a hold has the lock (it is under way), if
    // another generation moved it away since and a hold may have made a new
    // one, or if its mtime is not `seen` (held since); those are looked at
    // again later.
    static auto lockedToGo(int locked, const std::filesystem::path & dir, WallClock::time_point seen)
        -> std::optional<Removal>
    {
        // NOLINTNEXTLINE(bugprone-signed-bitwise): C API takes int flags.
        while (::flock(locked, LOCK_EX | LOCK_NB) != 0) {
            if (errno == EWOULDBLOCK) {
                return Removal{.what = Removal::kept};
            }
            if (errno != EINTR) {
                return Removal{.what = Removal::kept, .error = std::system_category().message(errno)};
            }
        }
        // Locked, the directory the path names stays it.
        struct stat named{};
        if (::stat(dir.c_str(), &named) != 0) {
            if (errno == ENOENT) {
                return Removal{.what = Removal::removed};
            }
            return Removal{.what = Removal::kept, .error = std::system_category().message(errno)};
        }
        struct stat opened{};
        if (::fstat(locked, &opened) != 0 || opened.st_dev != named.st_dev || opened.st_ino != named.st_ino) {
            return Removal{.what = Removal::kept};
        }
        std::error_code error;
        if (auto const mtime = std::filesystem::last_write_time(dir, error); !error && mtime != seen) {
            return Removal{.what = Removal::touched, .mtime = mtime};
        }
        return std::nullopt;
    }

    // Moves `dir` to a hidden name of this pid, past one an earlier run with
    // the same (reused) pid left.
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) auto moveAway(const std::filesystem::path & dir, const std::string & name)
        -> Removal
    {
        for (;;) {
            auto doomed = dir_ / ("." + name + "." + std::to_string(::getpid()) + "." + std::to_string(doomedCount_++));
            std::error_code error;
            std::filesystem::rename(dir, doomed, error);
            if (!error) {
                doomed_.push_back(std::move(doomed));
                return {.what = Removal::removed};
            }
            if (error == std::errc::no_such_file_or_directory) {
                return {.what = Removal::removed};
            }
            if (error != std::errc::directory_not_empty && error != std::errc::file_exists
                && error != std::errc::is_a_directory) {
                return {.what = Removal::kept, .error = error.message()};
            }
        }
    }

    // What remove() moved away, and what an earlier run left so. One that
    // cannot be removed holds no root; the next start tries again.
    void removeDoomed() ABSL_LOCKS_EXCLUDED(mutex_)
    {
        std::vector<std::filesystem::path> doomed;
        {
            absl::MutexLock const lock(mutex_);
            doomed.swap(doomed_);
        }
        for (const auto & path : doomed) {
            std::error_code error;
            std::filesystem::remove_all(path, error);
            // Gone: another generation removed what it moved away.
            if (error && error != std::errc::no_such_file_or_directory) {
                logLine(
                    LogLevel::info,
                    {{"event", "session_roots_remove_failed"}, {"path", path.string()}, {"error", error.message()}});
            }
        }
    }

    ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) auto expireLocked(Clock::time_point now, WallClock::time_point wallNow) -> size_t
    {
        size_t ended = 0;
        for (auto it = held_.begin(); it != held_.end();) {
            // A hold under way is about to say its paths are roots.
            if (it->second.holding > 0) {
                ++it;
                continue;
            }
            if (now - it->second.last < ttl_) {
                // Its directory removed behind our back, with no hold making
                // it: the session ended there, and holds nothing.
                struct stat named{};
                if (::stat((dir_ / it->first).c_str(), &named) != 0 && errno == ENOENT) {
                    it = held_.erase(it);
                    ++ended;
                    continue;
                }
                ++it;
                continue;
            }
            // Held since, or kept: looked at again at the next expiry.
            auto const removal = remove(it->first, it->second.seen);
            if (removal.what == Removal::touched) {
                refresh(it->second, removal.mtime, now, wallNow);
            }
            if (removal.what != Removal::removed) {
                ++it;
                continue;
            }
            it = held_.erase(it);
            ++ended;
        }
        return ended;
    }

    Open open_;
    std::filesystem::path dir_;
    std::chrono::seconds ttl_;
    size_t cap_;
    absl::Mutex mutex_;
    std::map<std::string, Held, std::less<>> held_ ABSL_GUARDED_BY(mutex_);
    size_t holdersEvicted_ ABSL_GUARDED_BY(mutex_) = 0;
    std::vector<std::filesystem::path> doomed_ ABSL_GUARDED_BY(mutex_);
    size_t doomedCount_ ABSL_GUARDED_BY(mutex_) = 0;
    bool handingOver_ ABSL_GUARDED_BY(mutex_) = false;
};

} // namespace nixgrpc
