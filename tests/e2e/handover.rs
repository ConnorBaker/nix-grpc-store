//! tests/handover.nix: a node that is its own scheduler's only builder,
//! reloaded while a build runs into other configurations (its
//! specialisations).
use crate::fixtures::*;
use crate::harness::{MACHINE, STEP_SECS, collect, env, within, journal_count, metrics, query, retry, unit_result};

const UNIT: &str = "nix-grpc-daemon.service";
const CGROUP_PROCS: &str = "/sys/fs/cgroup/system.slice/nix-grpc-daemon.service/cgroup.procs";
const METRICS_PORT: u16 = 9464;

fn main_pid() -> String {
    query(MACHINE, &["systemctl", "show", "-P", "MainPID", UNIT])
        .trim()
        .to_string()
}

fn exe(pid: &str) -> String {
    query(MACHINE, &["readlink", &format!("/proc/{pid}/exe")])
        .trim()
        .to_string()
}

fn alive(pid: &str) -> bool {
    run(&["test", "-d", &format!("/proc/{pid}")]).code == 0
}

// The processes of the unit, main and others. None once it has stopped.
fn unit_pids() -> Vec<String> {
    query(
        MACHINE,
        &[
            "sh",
            "-c",
            &format!("cat {CGROUP_PROCS} 2>/dev/null || true"),
        ],
    )
    .split_whitespace()
    .map(String::from)
    .collect()
}

fn store() -> String {
    // Short, so a refused build fails while the test still waits for it.
    format!("{STORE}&restart-grace=20")
}

fn build_argv<'a>(store: &'a str, slow: &'a str, tag: &'a str, hold: bool) -> Vec<&'a str> {
    vec![
        "nix",
        "build",
        "-L",
        "--no-link",
        "--print-out-paths",
        "--store",
        store,
        "--eval-store",
        "local",
        "-f",
        slow,
        "--argstr",
        "tag",
        tag,
        "--arg",
        "hold",
        if hold { "true" } else { "false" },
    ]
}

fn starts(tag: &str) -> usize {
    query(MACHINE, &["journalctl", "-u", tag])
        .lines()
        .filter(|l| l.contains(&format!("SLOW-STARTED-{tag}")))
        .count()
}

// A build through gRPC in unit `tag` that runs until `release`d; returns
// once it runs.
fn start_build(tag: &str) {
    start_build_with(tag, &[]);
}

// `start_build` with `extra` arguments to `nix build`.
fn start_build_with(tag: &str, extra: &[&str]) {
    let slow = env("NGS_SLOW_EXPR");
    let store = store();
    let out = format!(r#""$@" > /root/{tag}.out"#);
    let mut argv = vec![
        "systemd-run",
        "--unit",
        tag,
        // systemd-run looks up only `sh` on our PATH, the unit's is bare.
        "--setenv=PATH=/run/current-system/sw/bin",
        "sh",
        "-c",
        &out,
        "sh",
    ];
    argv.extend(build_argv(&store, &slow, tag, true));
    argv.extend(extra);
    succeed(&argv);
    retry(&[(MACHINE, tag)], "the build started", || starts(tag) > 0);
}

// Lets the running build of `tag` end: its builder reads a line from the
// fifo in its build directory. Nix starts a builder with its base name as
// argv[0], so the command line is `sh -c mkfifo ...`, which this probe's
// own does not start with. The fifo is opened without blocking: with no
// reader the open fails instead of waiting for one.
fn try_release(tag: &str) -> bool {
    let script = r#"p=$(pgrep -f "^sh -c mkfifo release; echo SLOW-STARTED-$1 ") && python3 -c '
import os, sys
os.write(os.open(sys.argv[1], os.O_WRONLY | os.O_NONBLOCK), b"\n")' "/proc/$p/cwd/release""#;
    run(&["sh", "-c", script, "sh", tag]).code == 0
}

// Releases the build of `tag` once its builder reads the fifo; its client
// ending first fails the wait.
fn release(tag: &str) {
    retry(&[(MACHINE, tag)], &format!("{tag} released"), || try_release(tag));
}

// Waits for the build in unit `tag` and checks that it ran once, succeeded
// and left a valid output.
fn finished_once(tag: &str) {
    retry(&[], &format!("{tag} ended"), || {
        assert_eq!(starts(tag), 1, "build {tag} was started again");
        !matches!(unit_state(tag).as_str(), "active" | "activating")
    });
    assert_eq!(
        unit_result(MACHINE, tag),
        "success",
        "{}",
        query(MACHINE, &["journalctl", "-u", tag])
    );
    assert_no_journal(tag, "asking the scheduler again");
    let out = succeed(&["cat", &format!("/root/{tag}.out")])
        .trim()
        .to_string();
    succeed(&["nix-store", "--verify-path", &out]);
    assert_eq!(succeed(&["cat", &out]).trim(), tag);
}

// A short build, which has to succeed: one the daemon refuses fails once
// the store's restart-grace has run out. Returns its output.
fn quick_build(tag: &str) -> String {
    let slow = env("NGS_SLOW_EXPR");
    let store = store();
    let out = run(&build_argv(&store, &slow, tag, false));
    assert_eq!(out.code, 0, "build {tag} failed:\n{}", out.combined());
    out.stdout.trim().to_string()
}

// The live processes whose temp roots name `path`: the nix-daemon
// connections that keep it from the garbage collector.
fn holders(path: &str) -> Vec<String> {
    query(
        MACHINE,
        &[
            "sh",
            "-c",
            r#"for f in $(grep -lF -e "$1" /nix/var/nix/temproots/* 2>/dev/null); do
  p=${f##*/}; [ -d "/proc/$p" ] && echo "$p"; done; true"#,
            "sh",
            path,
        ],
    )
    .split_whitespace()
    .map(String::from)
    .collect()
}

// The session links (src/daemon/session-roots.hh) that root `path`.
fn session_links(path: &str) -> Vec<String> {
    query(
        MACHINE,
        &["sh", "-c", "nix-store -q --roots \"$1\" | grep -o '^/var/lib/nix-grpc-daemon/sessions/[^ ]*'; true", "sh", path],
    )
    .split_whitespace()
    .map(String::from)
    .collect()
}

// Ends the sessions that hold `path`, as their expiry would.
fn unlink_sessions(path: &str) {
    for link in session_links(path) {
        run(&["rm", "-f", &link]);
    }
}

// The connections of process `pid` to the nix-daemon: its unix sockets whose
// peer is the nix-daemon socket's side of a connection. `ss -xpn` fields:
// netid, state, queues, local path and inode, peer path and inode, process.
fn daemon_connections(pid: &str) -> usize {
    query(
        MACHINE,
        &[
            "bash",
            "-c",
            r#"set -o pipefail
ss -xpn | awk -v me="pid=$1," '
  { line[NR] = $0; peer[NR] = $8 }
  $5 ~ /daemon-socket\/socket$/ { daemon[$6] = 1 }
  END { for (i = 1; i <= NR; i++) if (index(line[i], me) && (peer[i] in daemon)) n++; print n + 0 }'"#,
            "sh",
            pid,
        ],
    )
    .trim()
    .parse()
    .expect("a count")
}

// `config` is a path under the base system: a specialisation, or `.` for
// the configuration they are of.
fn switch_to(config: &str) -> crate::harness::Out {
    let bin = format!(
        "{}/{config}/bin/switch-to-configuration",
        env("NGS_BASE_SYSTEM")
    );
    run(&[&bin, "test"])
}

// The upgrade: a switch to a configuration with another daemon package
// reloads the unit. Returns the old and the new main process once the node
// is handed over.
fn hand_over_to(config: &str) -> (String, String) {
    let old = main_pid();
    let handed = journal_count(MACHINE, UNIT, "event=handed_over pid=");
    let out = switch_to(config);
    assert_eq!(out.code, 0, "{}", out.combined());
    wait_journal_above(UNIT, "event=handed_over pid=", handed, &[UNIT]);
    let new = main_pid();
    assert_ne!(new, old, "no new main process after the reload");
    (old, new)
}

// Whether `pid` holds a lock on the database of substituter lookups. SQLite
// keeps one on its WAL index while a connection is open, and fork() does not
// pass it on: a process that serves on a connection its parent opened holds
// none.
fn locks_lookups(pid: &str) -> bool {
    let inode = query(MACHINE, &["sh", "-c", "stat -c %i /var/cache/nix-grpc-daemon/nix/*.sqlite-shm"]);
    let inode = format!(":{}", inode.trim());
    query(MACHINE, &["cat", "/proc/locks"]).lines().any(|line| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        fields.get(4) == Some(&pid) && fields.get(5).is_some_and(|dev| dev.ends_with(&inode))
    })
}

// A configuration whose daemon is not the running configuration's.
fn other() -> &'static str {
    let next = format!("{}/specialisation/next", env("NGS_BASE_SYSTEM"));
    let resolve = |path: &str| query(MACHINE, &["readlink", "-f", path]).trim().to_string();
    if resolve("/run/current-system") == resolve(&next) {
        "."
    } else {
        "specialisation/next"
    }
}

// When systemd last heard from the unit's main process, on its monotonic
// clock; 0 while the unit's watchdog is stopped.
fn watchdog_ping() -> u64 {
    let stamp = query(
        MACHINE,
        &["systemctl", "show", "-P", "WatchdogTimestampMonotonic", UNIT],
    );
    stamp.trim().parse().unwrap_or(0)
}

// Whether process `pid` wrote a line with `event` to the journal.
fn logged(pid: &str, event: &str) -> bool {
    let own = format!("_PID={pid}");
    let journal = query(MACHINE, &["journalctl", "--no-pager", &own]);
    journal.contains(event)
}

// How many clients the scheduler behind the metrics port has; 0 while
// nothing answers there.
fn sched_clients() -> f64 {
    let url = format!("http://127.0.0.1:{METRICS_PORT}/metrics");
    let out = run(&["curl", "-sf", &url]);
    let count = out
        .stdout
        .lines()
        .find_map(|l| l.strip_prefix(r#"nix_grpc_sched{kind="clients"} "#))
        .and_then(|n| n.trim().parse().ok());
    count.unwrap_or(0.0)
}

#[test]
fn a_reload_hands_the_node_over_while_a_build_runs() {
    quick_build("warm");
    assert_eq!(unit_state(UNIT), "active");
    // Two builds: every slot of the node is taken (tests/handover.nix).
    start_build("long");
    start_build("fill");
    let placed = "event=assigned drv=.*-slow-long.drv";
    let before = journal_count(MACHINE, UNIT, placed);
    let draining = journal_count(MACHINE, UNIT, "event=draining");
    let target = other();
    let (old, new) = hand_over_to(target);
    let new_exe = exe(&new);
    assert_ne!(new_exe, exe(&old));
    if target == "specialisation/next" {
        assert!(new_exe.contains("nix-grpc-daemon-next"), "{new_exe}");
    }
    assert_journal(UNIT, &format!("event=handed_over pid={new}$"));
    assert!(locks_lookups(&new), "the new generation serves lookups on a connection opened before a fork");
    // The old generation drains, as builds arrived when this node refused
    // them.
    wait_journal_above(UNIT, "event=draining", draining, &[UNIT]);

    // The new main process got systemd's notify socket from the old one:
    // its pings reach the unit's watchdog, which would end the unit without
    // them, and a restart of the unit would bring another main process.
    let pinged = watchdog_ping();
    retry(
        &[(MACHINE, UNIT)],
        "the unit's main process pinged the watchdog",
        || watchdog_ping() > pinged,
    );
    assert_eq!(main_pid(), new, "the unit was restarted");

    // The old scheduler sent its clients over: the new one, which serves
    // the metrics on the port the old one had, has both.
    retry(
        &[(MACHINE, "long"), (MACHINE, "fill")],
        "the clients of the running builds came to the new scheduler",
        || sched_clients() >= 2.0,
    );

    // They ask it for the builds that still run at the old process, and
    // say so: those take no slot here, and the new generation takes a
    // build while the old one runs as many as the node has slots.
    quick_build("after");
    for tag in ["long", "fill"] {
        assert_eq!(
            unit_state(tag),
            "active",
            "{tag} was over before the build after it, which then proves nothing"
        );
    }
    assert_eq!(
        journal_count(MACHINE, UNIT, placed),
        before,
        "the new scheduler placed a build that runs at the old process"
    );

    // Both builds complete, once, and their outputs are valid.
    for tag in ["long", "fill"] {
        release(tag);
        finished_once(tag);
    }

    // The old process goes once its build is over, and the new one sees it go.
    retry(&[], "the old generation exited", || !alive(&old));
    assert_journal(UNIT, "event=handed_over_exit");
    wait_journal_above(
        UNIT,
        &format!("event=predecessor_exited pid={old}$"),
        0,
        &[UNIT],
    );
    assert_eq!(main_pid(), new);
    assert_eq!(unit_state(UNIT), "active");
    quick_build("later");
    // The old process left by its own exit.
    assert_no_journal(UNIT, "terminate called");
}

// The new generation is told to stop while the old one still builds: it
// drains and waits for the old one, whose build systemd would end with the
// unit's main process.
#[test]
fn a_stop_after_a_handover_waits_for_the_old_generation() {
    quick_build("warm-stop");
    start_build("stop-long");
    let (old, new) = hand_over_to(other());
    succeed(&["kill", "-TERM", &new]);
    retry(
        &[(MACHINE, UNIT)],
        "the new generation drains",
        || logged(&new, "event=draining"),
    );
    release("stop-long");
    finished_once("stop-long");
    retry(&[], "the old generation exited", || !alive(&old));
    wait_journal_above(
        UNIT,
        &format!("event=predecessor_exited pid={old}$"),
        0,
        &[UNIT],
    );
    retry(&[], "the stopped generation exited", || !alive(&new));
}

// A main process from before takeovers offers none: the reload's command
// fails and the process serves on, untouched. Any process that does not
// listen for a successor stands for it.
#[test]
fn a_main_process_without_an_offer_serves_on() {
    let unit = "no-offer";
    succeed(&["systemd-run", "--unit", unit, "sleep", "infinity"]);
    let pid = query(MACHINE, &["systemctl", "show", "-P", "MainPID", unit])
        .trim()
        .to_string();
    assert!(alive(&pid), "unit {unit} has no main process: {pid}");
    // The daemon's executable, from the unit once a build has started it.
    quick_build("no-offer-warm");
    let daemon = exe(&main_pid());
    let out = run(&[&daemon, "--take-over", &pid]);
    assert_ne!(
        out.code,
        0,
        "--take-over of a process without an offer succeeded:\n{}",
        out.combined()
    );
    assert!(
        out.stderr
            .contains(&format!("process {pid} offers no takeover")),
        "{}",
        out.combined()
    );
    assert!(alive(&pid), "the process without an offer was signalled");
    assert_eq!(unit_state(UNIT), "active");
    succeed(&["systemctl", "stop", unit]);
}

// The new generation cannot start: the reload fails and the old one takes
// builds again at once.
#[test]
fn a_takeover_that_fails_leaves_the_old_generation_serving() {
    quick_build("warm-broken");
    start_build("broken-long");
    let old = main_pid();
    let failed = journal_count(MACHINE, UNIT, "event=takeover_failed");
    let out = switch_to("specialisation/broken");
    assert_ne!(
        out.code, 0,
        "the reload into a daemon that cannot start succeeded"
    );
    wait_journal_above(UNIT, "event=takeover_failed", failed, &[UNIT]);
    assert_eq!(main_pid(), old);
    quick_build("broken-after");
    assert!(!metrics(MACHINE, METRICS_PORT).is_empty());
    release("broken-long");
    finished_once("broken-long");
    // No successor is left in the unit.
    assert_eq!(unit_pids(), vec![old]);
}

// After a takeover the unit's main process is one systemd did not start. A
// stop still has to drain it, as it drains one systemd started, and with it
// the old generation that still drains; a build on each completes once.
#[test]
fn a_stop_after_a_takeover_drains_and_the_running_builds_complete_once() {
    quick_build("warm-stopped");
    start_build("stopped-old");
    let (old, new) = hand_over_to(other());
    start_build("stopped-new");
    let kills = journal_count(MACHINE, UNIT, "SIGKILL");
    succeed(&["systemctl", "stop", "--no-block", UNIT]);
    // The stop drains: had it killed the held builds, they would not finish
    // once below, and the journal would count a SIGKILL.
    within(STEP_SECS, "the stop drains", || match unit_state(UNIT).as_str() {
        "deactivating" => true,
        "active" => false,
        s => panic!(
            "the stop did not drain: {s}\n{}",
            query(MACHINE, &["journalctl", "-u", UNIT, "--no-pager"])
        ),
    });
    assert!(alive(&old) && alive(&new), "a generation did not drain");
    release("stopped-old");
    release("stopped-new");
    finished_once("stopped-old");
    finished_once("stopped-new");
    within(STEP_SECS, "the stopped daemon ended", || ended(UNIT));
    assert_eq!(
        journal_count(MACHINE, UNIT, "SIGKILL"),
        kills,
        "the stop killed processes"
    );
    assert_eq!(unit_result(MACHINE, UNIT), "success");
    // The socket starts it again.
    quick_build("after-stopped");
}

// systemd kills a reload that takes too long. The new generation it started
// dies with it, and the old one serves on.
#[test]
fn a_reload_that_systemd_times_out_leaves_the_old_generation_serving() {
    quick_build("warm-timeout");
    let old = main_pid();
    let gave_up = journal_count(MACHINE, UNIT, "systemd gave up on the reload");
    let unanswered = journal_count(MACHINE, UNIT, "sent no sockets");
    // The old process answers nothing, so the new one waits for the sockets.
    succeed(&["kill", "-STOP", &old]);
    let out = switch_to("specialisation/quick-timeout");
    let timed_out = query(MACHINE, &["journalctl", "-u", UNIT, "--no-pager"])
        .contains("Reload operation timed out");
    let others: Vec<String> = unit_pids().into_iter().filter(|p| *p != old).collect();
    let mut left = others.clone();
    retry(&[], "the successors exited", || {
        left.retain(|p| alive(p));
        left.is_empty()
    });
    // It may be gone: the unit's watchdog ends a main process stopped for
    // longer than its limit, as when the successor outlives the reload.
    let _ = run(&["kill", "-CONT", &old]);
    assert_ne!(out.code, 0, "the reload succeeded:\n{}", out.combined());
    assert!(timed_out, "systemd did not time the reload out");
    assert!(
        left.is_empty(),
        "the successor outlived the reload: {left:?} of {others:?}"
    );
    wait_journal_above(UNIT, "systemd gave up on the reload", gave_up, &[UNIT]);
    // Not after its own wait for the sockets (30 s), which systemd's 5 s
    // came well before.
    assert_eq!(
        journal_count(MACHINE, UNIT, "sent no sockets"),
        unanswered,
        "the successor left on its own wait, not with the reload"
    );
    assert_eq!(main_pid(), old);
    quick_build("timeout-after");
}

// The client of a build that runs across a takeover goes for good. Once the
// old scheduler's hold of the build is over (Core::holdMs, 60 s) it revokes
// the build; with no call left the old generation's builder ends it, and the
// old generation, with nothing left to drain, exits.
#[test]
fn the_hold_of_a_build_nobody_follows_after_a_takeover_ends_in_a_revoke() {
    quick_build("warm-orphan");
    start_build("orphan");
    let (old, _) = hand_over_to(other());
    succeed(&["systemctl", "kill", "--signal=KILL", "orphan"]);
    within(60, "the orphan's build revoked once uncalled", || {
        journal_count(MACHINE, UNIT, "event=revoked_uncalled drv=.*-slow-orphan.drv") > 0
    });
    within(STEP_SECS, "the old generation exited", || !alive(&old));
    quick_build("after-orphan");
}

// The client of a build that runs across a takeover goes for good. Once its
// linger on the old generation is over, its call there gone, the build is
// revoked, and the old generation, with nothing left to drain, exits.
#[test]
fn a_build_nobody_follows_after_a_takeover_is_revoked_once_its_linger_is_over() {
    quick_build("warm-orphan-linger");
    assert_eq!(unit_state(UNIT), "active");
    let expired = journal_count(
        MACHINE,
        UNIT,
        "event=linger_expired drv=.*-slow-orphan-linger.drv state=assigned",
    );
    start_build_with("orphan-linger", &["--option", "grpc-linger", "70"]);
    let (old, _) = hand_over_to(other());
    succeed(&["systemctl", "kill", "--signal=KILL", "orphan-linger"]);
    wait_journal_above(
        UNIT,
        "event=linger_expired drv=.*-slow-orphan-linger.drv state=assigned",
        expired,
        &[UNIT],
    );
    // Its call is gone, so the build ends within a poll of the revoke
    // (0.011 to 0.203 s after the linger's end in earlier runs), and the
    // old generation with it (0.02 to 4.3 s later in earlier runs).
    within(60, "the orphan's build revoked once uncalled", || {
        journal_count(MACHINE, UNIT, "event=revoked_uncalled drv=.*-slow-orphan-linger.drv") > 0
    });
    within(STEP_SECS, "the old generation exited", || !alive(&old));
    quick_build("after-orphan-linger");
    assert_eq!(unit_state(UNIT), "active");
}

// The client of a build that runs across a takeover is sent to the new
// generation and follows its build on: its call stays on the old one. The
// old one's linger for that client runs out (longer than the hold,
// Core::holdMs, so the linger binds) while the build runs; the build must
// still finish once.
#[test]
fn a_build_followed_across_a_takeover_outlives_the_old_generations_linger() {
    quick_build("warm-follow");
    let expired = journal_count(
        MACHINE,
        UNIT,
        "event=linger_expired drv=.*-slow-follow.drv state=assigned",
    );
    start_build_with("follow", &["--option", "grpc-linger", "70"]);
    hand_over_to(other());
    wait_journal_above(
        UNIT,
        "event=linger_expired drv=.*-slow-follow.drv state=assigned",
        expired,
        &[UNIT],
    );
    // Revoked there once no call waits for it: its client's does. The mark
    // comes with the linger's end; a revoke outright never marks it, and
    // its client builds again.
    retry(
        &[(MACHINE, "follow")],
        "the followed build marked to be revoked once uncalled",
        || journal_count(MACHINE, UNIT, "event=revoke_once_uncalled drv=.*-slow-follow.drv") > 0,
    );
    // Marked, it runs on while its client's call waits: held for
    // `FOLLOW_HOLD_STEPS` steps after the mark, through as many of the
    // builder's cancel polls (every 200 ms), it is neither ended nor started
    // again.
    for _ in 0..FOLLOW_HOLD_STEPS {
        assert_eq!(
            journal_count(MACHINE, UNIT, "event=revoked_uncalled drv=.*-slow-follow.drv"),
            0,
            "the followed build was revoked while its client waited"
        );
        assert_eq!(starts("follow"), 1, "build follow was started again");
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    release("follow");
    finished_once("follow");
}

// Steps of 500 ms a followed build is held after its mark: 20 s at the
// least, 100 of the builder's cancel polls.
const FOLLOW_HOLD_STEPS: u32 = 40;

// Connects to the main process's takeover offer from a process that is not
// its successor: it is refused and the main process serves on.
fn refused(prefix: &str, what: &str) {
    let pid = main_pid();
    let refusals = journal_count(MACHINE, UNIT, "event=takeover_refused");
    let script = format!(
        "import socket; s = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET); \
         s.connect(b'\\0nix-grpc-daemon/takeover/{pid}'); \
         print('received', len(s.recv(8192)))"
    );
    let out = succeed(&[
        "sh",
        "-c",
        &format!(r#"{prefix} python3 -c "$1""#),
        "connect",
        &script,
    ]);
    assert_eq!(out.trim(), "received 0", "{what}: the offer answered");
    assert!(
        journal_count(MACHINE, UNIT, "event=takeover_refused") > refusals,
        "{what}: no takeover_refused"
    );
    assert_eq!(main_pid(), pid);
    quick_build(&format!("refused-{}", refusals + 1));
}

#[test]
fn the_offer_refuses_another_unit_and_another_user() {
    quick_build("warm-refused");
    // Same user, another cgroup: that of the e2e agent's unit.
    refused(
        "exec setpriv --reuid=nix-grpc-daemon --regid=nix-grpc-daemon --clear-groups",
        "another cgroup",
    );
    // Same cgroup, another user: root moved into the unit.
    refused(&format!("echo $$ > {CGROUP_PROCS} && exec"), "another user");
}

// A reload while the previous generation still drains, and another: the
// second generation, with nothing of its own to drain, exits while the first
// still builds, and the main process sees the first one go itself.
#[test]
fn a_middle_generation_exits_once_drained_while_the_first_still_builds() {
    quick_build("warm-chain");
    start_build("chain");
    let (first, second) = hand_over_to(other());
    quick_build("chain-second");
    let (_, third) = hand_over_to(other());
    quick_build("chain-third");
    within(STEP_SECS, "the second generation exited", || !alive(&second));
    assert_eq!(
        unit_state("chain"),
        "active",
        "the long build was over too soon"
    );
    assert!(alive(&first), "the first generation left early");
    release("chain");
    finished_once("chain");
    within(STEP_SECS, "the first generation exited", || !alive(&first));
    assert_eq!(main_pid(), third);
    within(
        10,
        "the main process saw the first generation exit",
        || logged(&third, &format!("event=predecessor_exited pid={first}")),
    );
    assert_eq!(unit_state(UNIT), "active");
    quick_build("chain-later");
}

// Steps of 500 ms the main process is watched draining while the oldest
// generation still builds: 10 s, ten of its checks (one a second).
const STOP_HOLD_STEPS: u32 = 20;

// After two reloads the second generation is gone, by itself or killed,
// while the first still builds. A stop then drains the main process, which
// stays until the first generation's build is over: had it exited, systemd
// would have killed that build (KillMode=mixed).
#[test]
fn the_main_process_outlives_the_first_generation_once_the_second_is_gone() {
    quick_build("warm-oldest");
    start_build("oldest");
    let (first, second) = hand_over_to(other());
    let (_, third) = hand_over_to(other());
    // A generation that waits for its predecessor would not go by itself.
    let _ = run(&["kill", "-KILL", &second]);
    within(STEP_SECS, "the second generation gone", || !alive(&second));
    within(
        10,
        "the main process saw the second generation go",
        || logged(&third, &format!("event=predecessor_exited pid={second}")),
    );
    let kills = journal_count(MACHINE, UNIT, "SIGKILL");
    succeed(&["systemctl", "stop", "--no-block", UNIT]);
    within(10, "the main process drains", || {
        logged(&third, "event=draining")
    });
    for _ in 0..STOP_HOLD_STEPS {
        assert!(
            alive(&third),
            "the main process exited while the first generation still built\n{}",
            query(MACHINE, &["journalctl", "-u", UNIT, "--no-pager"])
        );
        assert!(alive(&first), "the first generation was gone before its build was over");
        assert_eq!(unit_state("oldest"), "active", "the first generation's build ended early");
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    release("oldest");
    finished_once("oldest");
    within(STEP_SECS, "the stopped daemon ended", || {
        !matches!(unit_state(UNIT).as_str(), "active" | "deactivating")
    });
    assert_eq!(
        journal_count(MACHINE, UNIT, "SIGKILL"),
        kills,
        "the stop killed processes"
    );
    assert_eq!(unit_result(MACHINE, UNIT), "success");
    // The socket starts it again.
    quick_build("after-oldest");
}

// The sessions of a generation that handed over and still builds end once
// they are past their expiry, though it lives on for its build. Their links
// are the node's: the successor ends them, as the generation that hands over
// no longer expires (SessionRoots::handOver). A session's directory has the
// time of its last hold as its mtime, which the successor goes by: set back
// to a minute before the hour is over (SessionRoots::defaultTtl), so that it
// ends while the successor serves, not as it starts.
#[test]
fn a_generation_still_building_after_a_takeover_ends_its_sessions() {
    quick_build("warm-sessions");
    let held = quick_build("sessions-held");
    start_build("sessions-long");
    let links = session_links(&held);
    assert!(!links.is_empty(), "the session holds nothing, so its end proves nothing");
    for link in links {
        let (session, _) = link.rsplit_once('/').unwrap();
        succeed(&["touch", "-d", "59 minutes ago", session]);
    }
    let (old, _) = hand_over_to(other());
    within(STEP_SECS, "the old generation's session ended", || {
        session_links(&held).is_empty()
    });
    assert!(alive(&old), "the old generation exited, so this proves nothing");
    assert_eq!(unit_state("sessions-long"), "active");
    release("sessions-long");
    finished_once("sessions-long");
    within(STEP_SECS, "the old generation exited", || !alive(&old));
}

// A new generation with an idle timeout outlives its draining predecessor,
// then idles out, and systemd sees it go.
#[test]
fn idle_exit_after_a_takeover_waits_for_the_predecessor() {
    quick_build("warm-idle");
    start_build("idle-long");
    let (old, new) = hand_over_to("specialisation/idle");
    release("idle-long");
    finished_once("idle-long");
    // A live session keeps the daemon up (idleExit). Removing the session
    // directories ends them: the new generation drops a session whose
    // directory is gone at its next expiry.
    within(STEP_SECS, "the old generation exited", || !alive(&old));
    succeed(&["sh", "-c", "rm -rf /var/lib/nix-grpc-daemon/sessions/*"]);
    // 20 s idle timeout, counted from the last call (28.5 s at most in
    // earlier runs).
    within(STEP_SECS, "the daemon idled out", || ended(UNIT));
    assert!(!alive(&old) && !alive(&new));
    let log = query(MACHINE, &["journalctl", "-u", UNIT, "--no-pager"]);
    let at = |what: &str| {
        log.lines()
            .position(|l| l.contains(&format!("nix-grpc-daemon[{new}]:")) && l.trim_end().ends_with(what))
            .unwrap_or_else(|| panic!("no {what} from {new}:\n{log}"))
    };
    assert!(
        at(&format!("event=predecessor_exited pid={old}")) < at("event=idle_exit"),
        "the new generation idled out while its predecessor drained"
    );
    assert_eq!(unit_result(MACHINE, UNIT), "success");
    assert!(unit_pids().is_empty(), "{:?}", unit_pids());
    quick_build("after-idle");
}

// The new generation is killed while the old one still builds: the unit
// restarts, and the client gets its build, if need be from a new start.
#[test]
fn a_crash_of_the_new_generation_is_recovered_from() {
    quick_build("warm-crash");
    start_build("crash-long");
    let (_, new) = hand_over_to(other());
    succeed(&["kill", "-KILL", &new]);
    // Its client builds again: release each build until it ends.
    retry(&[], "crash-long ended", || {
        let _ = try_release("crash-long");
        ended("crash-long")
    });
    assert_eq!(
        unit_result(MACHINE, "crash-long"),
        "success",
        "{}",
        query(MACHINE, &["journalctl", "-u", "crash-long"])
    );
    println!("crash-long started {} times", starts("crash-long"));
    quick_build("after-crash");
}

// tests/handover.nix's NGS_GC_EXPR: the farm's store loses an input between
// the client's plan, which counted it present, and the build that needs it.

// `input` of NGS_GC_EXPR for `tag`, built by the node itself: no farm
// session holds it. Returns its path.
fn input_built_here(tag: &str) -> String {
    let expr = env("NGS_GC_EXPR");
    succeed(&[
        "nix", "build", "--no-link", "--print-out-paths", "-f", &expr, "--argstr", "tag", tag, "input",
    ])
    .trim()
    .to_string()
}

// The client builds `consumer` in unit `tag`. Returns once the slow build it
// waits for runs: the client has planned, with the input present.
fn start_consumer(tag: &str) {
    let expr = env("NGS_GC_EXPR");
    let store = format!("{}&reschedule-retries=2", store());
    let out = format!(r#""$@" > /root/{tag}.out"#);
    succeed(&[
        "systemd-run", "--unit", tag, "--setenv=PATH=/run/current-system/sw/bin", "sh", "-c", &out, "sh",
        "nix", "build", "-L", "--no-link", "--print-out-paths", "--store", &store, "--eval-store", "local",
        "-f", &expr, "--argstr", "tag", tag, "consumer",
    ]);
    within(STEP_SECS, "the slow build started", || starts(tag) > 0);
}

// The processes whose temp roots name `path` and that serve a connection of
// nix-grpc-daemon's (a nix-daemon worker whose unix socket's peer is in
// nix-grpc-daemon's unit), not a `nix` client's. `ss -xpn` fields: netid,
// state, queues, local path and inode, peer path and inode, process.
fn daemon_holders(path: &str) -> Vec<String> {
    let served = query(
        MACHINE,
        &[
            "bash",
            "-c",
            r#"set -o pipefail
ss -xpn | awk -v ours=" $1 " '
  match($0, /pid=[0-9]+/) { pid = substr($0, RSTART + 4, RLENGTH - 4); line[NR] = pid; local[NR] = $6
    if (index(ours, " " pid " ")) theirs[$8] = 1 }
  END { for (i = 1; i <= NR; i++) if ((i in line) && (local[i] in theirs)) print line[i] }'"#,
            "sh",
            &unit_pids().join(" "),
        ],
    );
    let served: Vec<&str> = served.split_whitespace().collect();
    holders(path).into_iter().filter(|p| served.contains(&p.as_str())).collect()
}

fn log_of(tag: &str) -> String {
    query(MACHINE, &["journalctl", "-u", tag])
}

// Built again on the one builder, with no cache to tell whether it was lost:
// given back unnamed, the client would ask the scheduler until its
// reschedule-retries ran out.
#[test]
fn an_input_collected_after_the_plan_is_built_again() {
    let tag = "gc-lost";
    let input = input_built_here(tag);
    start_consumer(tag);
    // The session's link and the nix-grpc-daemon connections holding it end,
    // as at the session's expiry.
    let held = || {
        unlink_sessions(&input);
        daemon_holders(&input)
    };
    collect(MACHINE, &input, held, || format!("\nnix-grpc-daemon's: {:?}", unit_pids()));
    let gate = format!("{tag}-gate");
    within(STEP_SECS, "the slow build released", || try_release(&gate));
    within(STEP_SECS, &format!("{tag} ended"), || ended(tag));
    let log = log_of(tag);
    assert!(log.contains(&format!("farm lacks '{input}'")), "not built again:\n{log}");
    assert_eq!(unit_result(MACHINE, tag), "success", "{log}");
    assert!(!log.contains("gave up after"), "{log}");
    assert_eq!(log.matches(&format!("GC-INPUT-BUILT-{tag}")).count(), 1, "{log}");
    succeed(&["nix-store", "--verify-path", &input]);
}

// The farm holds an input it told the client is present, for the client's
// session, from the plan on: as a local nix-daemon's goals root an output
// before they check it.
#[test]
fn an_input_the_plan_counted_present_stays_held() {
    let tag = "gc-held";
    let input = input_built_here(tag);
    assert!(holders(&input).is_empty(), "{:?} hold {input} before the plan", holders(&input));
    start_consumer(tag);
    assert!(!session_links(&input).is_empty(), "the plan left {input} unheld");
    let deleted = run(&["nix-store", "--delete", &input]);
    assert_ne!(deleted.code, 0, "{input} deleted although held");
    assert!(deleted.combined().contains("still alive"), "{}", deleted.combined());
    let gate = format!("{tag}-gate");
    within(STEP_SECS, "the slow build released", || try_release(&gate));
    within(STEP_SECS, &format!("{tag} ended"), || ended(tag));
    let log = log_of(tag);
    assert_eq!(unit_result(MACHINE, tag), "success", "{log}");
    assert!(!log.contains("farm lacks"), "{log}");
    assert!(!log.contains(&format!("GC-INPUT-BUILT-{tag}")), "built again: {log}");
}

// What the garbage collector takes between the worker's query and its hold
// is not answered present. A client copies PATHS paths the worker has, from a
// store of its own. The worker holds them for its session one indirect root
// at a time, in store path order. Once it registered the first, the test
// stops nix-grpc-daemon and the collector deletes the last 2000; then the
// daemon goes on. (A collector still running after 5 s is let go, and the
// daemon stopped again.) A path answered present but held only after it
// was gone is neither copied nor there afterwards. A path answered absent is
// copied, and is there.
#[test]
fn a_path_collected_before_it_is_held_is_not_answered_present() {
    const PATHS: usize = 40000;
    let script = r#"set -eu
# In memory: the node's disk has too few inodes for these.
n=$1; dir=/dev/shm/gc-race; mkdir -p $dir/files
nonce=$(cat /proc/sys/kernel/random/uuid)
i=0; while [ $i -lt $n ]; do echo "gc-race $nonce $i" > $dir/files/$i; i=$((i + 1)); done
find $dir/files -type f | xargs nix-store --add | sort > $dir/paths
nix copy --no-check-sigs --to "local?root=$dir/src" --stdin < $dir/paths
roots=/nix/var/nix/gcroots/auto
before=$(ls $roots | wc -l)
worker=$(systemctl show -P MainPID nix-grpc-daemon.service)
nix copy --no-check-sigs --from "local?root=$dir/src" --to "$2" --stdin < $dir/paths > $dir/copy.out 2>&1 &
copy=$!
# The worker's session registers the first path's link as an indirect
# root: the one new here. It stops at once, mid-hold, so the collector
# surely comes first for the paths it holds last.
polls=0
while [ "$(ls $roots | wc -l)" -le "$before" ]; do
  polls=$((polls + 1))
  kill -0 $copy 2>/dev/null || { echo "the copy ended before any hold"; cat $dir/copy.out; exit 1; }
done
sort -r $dir/paths | head -n 2000 > $dir/last
tries=0; waits=0; clear=0; : > $dir/delete.out
while :; do
  tries=$((tries + 1))
  kill -STOP $worker
  nix-store --delete $(cat $dir/last) >> $dir/delete.out 2>&1 &
  gc=$!
  w=0
  while kill -0 $gc 2>/dev/null && [ $w -lt 50 ]; do sleep 0.1; w=$((w + 1)); done
  waits=$((waits + w))
  kill -0 $gc 2>/dev/null || { clear=1; break; }
  kill $gc 2>/dev/null || true; wait $gc || true
  kill -CONT $worker
  [ $tries -lt 10 ] || break
done
held=$(( $(ls $roots | wc -l) - before ))
kill -CONT $worker
wait $gc || true
copied=0; wait $copy || copied=$?
lost=$(xargs nix-store --check-validity --print-invalid < $dir/paths | wc -l)
# The session ends, as at its expiry: its links, a file per path, would
# hold the node's disk for the tests after this one.
sessions=$({ nix-store -q --roots "$(head -n 1 $dir/paths)" | grep -o '^/var/lib/nix-grpc-daemon/sessions/[^/]*' || true; } | sort -u)
[ -z "$sessions" ] || rm -rf $sessions
echo "polls=$polls tries=$tries clear=$clear held=$held waits=$waits copy=$copied lost=$lost deleted=$(awk '/store paths deleted/ { n += $1 } END { print n + 0 }' $dir/delete.out)"
"#;
    let store = store();
    let out = succeed(&["bash", "-c", script, "sh", &PATHS.to_string(), &store]);
    println!("[e2e] gc race: {}", out.trim());
    let field = |name: &str| -> usize {
        out.split_whitespace()
            .find_map(|f| f.strip_prefix(&format!("{name}=")))
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("no {name} in {out}"))
    };
    assert_eq!(field("copy"), 0, "{out}");
    // The collector never finished beside the stopped hold.
    assert_eq!(field("clear"), 1, "the collector outlasted each stop, so this proves nothing: {out}");
    // The hold registers one indirect root at a time, in path order, so a
    // stop after its first leaves the last 2000 to the collector. A hold
    // that registered them all at once would leave none, and this test
    // would prove nothing: it fails here instead.
    assert!(field("deleted") > 0, "the collector took nothing, so this proves nothing: {out}");
    assert_eq!(field("lost"), 0, "answered present, then gone: {out}");
}

// Reloads while older generations still build, with a rollback among them:
// tests/handover.nix with `oldDaemon` runs these alone.
pub mod chain {
    use super::*;

    // A generation that drained lets go of its nix-daemon connections while
    // an older generation still builds. Its sessions' links are the node's:
    // they stay, for the generation that serves.
    #[test]
    fn a_drained_generation_keeps_no_nix_daemon_connection_while_an_older_one_builds() {
        quick_build("warm-roots");
        start_build("roots");
        let (_, second) = hand_over_to(other());
        let held = quick_build("roots-second");
        assert!(
            daemon_connections(&second) > 0,
            "the second generation has no nix-daemon connection, so its letting go proves nothing"
        );
        hand_over_to(other());
        within(STEP_SECS, "the second generation's nix-daemon connections ended", || {
            daemon_connections(&second) == 0
        });
        assert!(!session_links(&held).is_empty(), "the session's link went with its generation");
        assert_eq!(
            unit_state("roots"),
            "active",
            "the first generation's build was over, so this proves nothing"
        );
        release("roots");
        finished_once("roots");
    }

    // Steps of 500 ms a rollback's main process is watched draining while
    // the first generation still builds: 20 s, past the 6 s in which a
    // second generation that left at the takeover would have exited (its
    // 5 s shutdown grace and a second).
    const ROLLBACK_HOLD_STEPS: u32 = 40;

    // A rollback: the newest generation runs a daemon that predates the
    // links between generations (tests/handover.nix `old`) and watches its
    // predecessor alone. That one, having handed over to a successor that
    // does not watch the older generations, waits for them itself, so a
    // stop drains them all and the first generation's build completes.
    #[test]
    fn a_rollback_to_a_daemon_without_links_keeps_the_first_generations_build() {
        quick_build("warm-rollback");
        start_build("rollback");
        let first = main_pid();
        hand_over_to(other());
        let (_, third) = hand_over_to("specialisation/old");
        let old = env("NGS_OLD_DAEMON");
        assert!(exe(&third).starts_with(&old), "{} is not {old}", exe(&third));
        let kills = journal_count(MACHINE, UNIT, "SIGKILL");
        succeed(&["systemctl", "stop", "--no-block", UNIT]);
        within(10, "the main process drains", || logged(&third, "event=draining"));
        for _ in 0..ROLLBACK_HOLD_STEPS {
            assert!(
                alive(&third),
                "the main process exited while the first generation still built\n{}",
                query(MACHINE, &["journalctl", "-u", UNIT, "--no-pager"])
            );
            assert!(alive(&first), "the first generation was gone before its build was over");
            assert_eq!(unit_state("rollback"), "active", "the first generation's build ended early");
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
        release("rollback");
        finished_once("rollback");
        within(STEP_SECS, "the stopped daemon ended", || ended(UNIT));
        assert_eq!(
            journal_count(MACHINE, UNIT, "SIGKILL"),
            kills,
            "the stop killed processes"
        );
        assert_eq!(unit_result(MACHINE, UNIT), "success");
        // Back to this daemon for any test after: the socket starts it.
        let out = switch_to(".");
        assert_eq!(out.code, 0, "switch to the base configuration:\n{}", out.combined());
        quick_build("after-rollback");
    }
}
