use crate::fixtures::*;
use crate::harness::{ATTEMPT_SECS, COMMAND_SECS, MACHINE, POLL, STEP_SECS, journal, journal_count, listening, query, retry, sleep, unit_result};

/// A port nothing listens on is not open, even when the kernel gives the
/// probe that same port as its source. The probe runs in a network namespace
/// of its own whose ephemeral range is that one port, so the narrowing
/// reaches nothing else and needs no undoing.
#[test]
fn a_port_nothing_listens_on_is_not_open() {
    // The daemon's socket unit listens on 50051.
    succeed(&["bash", "-c", &listening(50051)]);
    let port = 50057;
    // In the namespace, an ss that failed in the if would read as closed; the
    // ss before it, under set -e, ends the script first.
    let script = format!(
        "set -e; ip link set lo up; sysctl -qw net.ipv4.ip_local_port_range='{port} {port}'; \
         ss -Hltn > /dev/null; \
         if {}; then echo open; ss -Htan 'sport = :{port}'; else echo closed; fi",
        listening(port)
    );
    let out = succeed(&["unshare", "-n", "bash", "-c", &script]);
    assert_eq!(out.trim(), "closed", "{port} found open, nothing listening:\n{out}");
}

#[test]
fn idle_exit_and_socket_activation() {
    succeed(&["systemctl", "stop", "nix-grpc-daemon.service"]);
    assert_eq!(unit_state("nix-grpc-daemon.service"), "inactive");
    let idle0 = journal_count(MACHINE, "nix-grpc-daemon", "event=idle_exit");
    let out = succeed(&["nix", "store", "info", "--json", "--store", STORE]);
    assert!(out.contains(r#""url":"grpc://127.0.0.1:50051"#), "{out}");
    // The daemon answers before it reports ready: the unit may still be "activating".
    wait_for_unit("nix-grpc-daemon.service");
    let pid = query(MACHINE, &["systemctl", "show", "-P", "MainPID", "nix-grpc-daemon.service"]);
    // The daemon exits when idle: its line and then its process gone, which
    // no new activation undoes, unlike the unit's state.
    wait_journal_above("nix-grpc-daemon", "event=idle_exit", idle0, &["nix-grpc-daemon"]);
    wait_until_succeeds(&["sh", "-c", &format!("! test -d /proc/{}", pid.trim())]);
    succeed(&["nix", "store", "info", "--store", STORE]);
}

/// Connects while the daemon exits, idle or on `systemctl stop`: the
/// connection must wait for the next daemon, not reach this one. strace holds
/// the daemon's main thread in its one sd_notify after READY=1, STOPPING=1
/// (the VM runs it without a watchdog), until the client is queued or served.
/// Each wait gives up after the harness's attempt bound, the hold after its
/// command bound; every helper's exit status and stderr end up in the output.
fn connect_during_exit(how: &str) {
    let (command, attempt, step) = (
        COMMAND_SECS.to_string(),
        ATTEMPT_SECS.to_string(),
        POLL.as_secs_f64().to_string(),
    );
    // The union's run() has no deadline (N5): `timeout COMMAND_SECS` is the
    // head's run_t(..., COMMAND_SECS).
    let out = run(
        &[
            "timeout",
            &command,
            "bash",
            "-c",
            r#"store=$1 how=$2 command=$3 attempt=$4 step=$5
               trap '' PIPE
               log=$(mktemp -d)
               said() { echo "$1: exit $2"; sed "s/^/$1: /" "$log/$1" 2>/dev/null; }
               # poll WHAT FEED CHECK...: until CHECK, at most $attempt s.
               poll() {
                 local what=$1 feed=$2 end=$((SECONDS + attempt)); shift 2
                 until "$@"; do
                   [ "$SECONDS" -lt "$end" ] || { echo "$what: gave up after $attempt s"; return 1; }
                   # curl reads its body before it sends or reads anything: an
                   # empty gRPC message sends the call and answers the pings.
                   [ "$feed" = 0 ] || printf '\0\0\0\0\0' >&4
                   sleep "$step"
                 done
                 echo "$what: yes"
               }
               timeout "$command" systemctl stop nix-grpc-daemon.service </dev/null >"$log/stop0" 2>&1
               said stop0 $?
               mkfifo "$log/hold"
               # A Connect call open until we close its input: it starts a
               # daemon, which cannot go idle while the call lasts.
               timeout "$command" curl -sS --http2-prior-knowledge -X POST -T - -H "content-type: application/grpc" \
                 -H "te: trailers" http://127.0.0.1:50051/nix.remote.NixRemote/Connect <"$log/hold" >/dev/null 2>"$log/curl" &
               curl=$!
               exec 4>"$log/hold"
               trap 'kill "$strace" 2>/dev/null; exec 4>&-' EXIT
               call() {
                 pid=$(systemctl show -P MainPID nix-grpc-daemon.service)
                 [ "$pid" != 0 ] && journalctl _PID="$pid" -o cat | grep -q "event=rpc_start method=Connect"
               }
               poll call 1 call || { exec 4>&-; wait "$curl"; said curl $?; exit; }
               # The daemon serves before it sends READY=1; only once systemd
               # has it is STOPPING=1 the main thread's one sd_notify left.
               active() { [ "$(systemctl show -P ActiveState nix-grpc-daemon.service)" = active ]; }
               poll active 1 active && was=active
               timeout "$command" strace -qq -o /dev/null -p "$pid" -e trace=sendto,sendmsg \
                 -e inject=sendto,sendmsg:delay_enter="$((command * 1000000))" </dev/null 2>"$log/strace" 4>&- &
               strace=$!
               traced() { grep -q "^TracerPid:[[:space:]]*[1-9]" "/proc/$pid/status" || ! kill -0 "$strace"; }
               poll traced 1 traced
               kill -0 "$strace" || { wait "$strace"; said strace $?; exec 4>&-; wait "$curl"; said curl $?; exit; }
               if [ "$how" = stop ]; then
                 timeout "$command" systemctl stop nix-grpc-daemon.service </dev/null >"$log/stop" 2>&1 4>&- &
                 stop=$!
                 stopping() { [ "$(systemctl show -P ActiveState nix-grpc-daemon.service)" = deactivating ]; }
                 poll stopping 1 stopping
               fi
               exec 4>&-
               wait "$curl"
               said curl $?
               # sendto or sendmsg (x86_64 44, 46; aarch64 206, 211) by an active unit
               # after the exit line: the daemon is in STOPPING=1, which follows it.
               exit_logged() { journalctl _PID="$pid" -o cat | grep -q -E "event=(idle|signal)_exit"; }
               stopping_held() { read -r nr rest <"/proc/$pid/syscall" && case $nr in 44|46|206|211) [ "$was" = active ] && exit_logged;; *) false;; esac; }
               poll held 0 stopping_held || echo "held at: $(cat "/proc/$pid/syscall")"
               echo "exit line: $(journalctl _PID="$pid" -o cat | grep -o -m1 -E "event=(idle|signal)_exit")"
               timeout "$attempt" nix store info --store "$store" </dev/null >"$log/client" 2>&1 &
               client=$!
               released() {
                 ss -Hltn "sport = :50051" | grep -q "^LISTEN *[1-9]" || ! kill -0 "$client" ||
                   journalctl _PID="$pid" -o cat | grep -A1000 -E "event=(idle|signal)_exit" | grep -q event=rpc_start
               }
               poll release 0 released
               kill "$strace"
               wait "$strace"
               said strace $?
               wait "$client"
               code=$?
               echo "client=$code"
               said client "$code"
               if [ "$how" = stop ]; then wait "$stop"; said stop $?; fi
               journalctl _PID="$pid" -o cat | awk '/event=(idle|signal)_exit/ { after = 1 } after && /event=rpc_start/ { n++ } END { print "late=" n + 0 }'"#,
            "bash",
            STORE,
            how,
            &command,
            &attempt,
            &step,
        ],
    );
    let o = out.combined();
    let left = if how == "stop" { "event=signal_exit" } else { "event=idle_exit" };
    assert!(o.contains("held: yes"), "the daemon never sat in STOPPING=1:\n{o}");
    assert!(o.contains(&format!("exit line: {left}")), "the daemon left another way:\n{o}");
    assert!(o.contains("client=0"), "the client failed:\n{o}");
    assert!(o.contains("late=0"), "the exiting daemon served it:\n{o}");
}

#[test]
fn a_connection_during_idle_exit_waits_for_the_next_daemon() {
    connect_during_exit("idle");
}

#[test]
fn a_connection_during_a_stop_waits_for_the_next_daemon() {
    connect_during_exit("stop");
}

#[test]
fn nix_daemon_restart_does_not_fail_the_next_rpc() {
    let p = hello_path();
    write_file("/tmp/warm", "warm");
    succeed(&["nix", "store", "add", "--store", STORE, "/tmp/warm"]);
    assert_journal(
        "nix-daemon",
        "accepted connection from pid .*nix-grpc-daemon",
    );
    let main_pid = || {
        query(
            MACHINE,
            &["systemctl", "show", "-P", "MainPID", "nix-daemon.service"],
        )
    };
    let pid = main_pid();
    // SIGKILL, like a crashed container: no orderly close of the pooled connections.
    succeed(&["systemctl", "kill", "-s", "KILL", "nix-daemon.service"]);
    // Gone is all this waits for: every builder probes nix-daemon every 10 s,
    // and through its socket the next probe starts a new one, maybe at once.
    wait_until_succeeds(&["sh", "-c", &format!("! test -d /proc/{}", pid.trim())]);
    succeed(&["systemctl", "start", "nix-daemon.socket"]);
    succeed(&["nix", "path-info", "--store", STORE, p]);
    write_file("/tmp/warm", "again");
    succeed(&["nix", "store", "add", "--store", STORE, "/tmp/warm"]);
}

fn build_argv<'a>(store: &'a str, file: &'a str) -> Vec<&'a str> {
    vec![
        "nix",
        "build",
        "--store",
        store,
        "--eval-store",
        "local",
        "--impure",
        "--no-link",
        "-f",
        file,
    ]
}

#[test]
fn a_failed_connection_while_nix_daemon_is_down_does_not_poison_the_worker() {
    let unit = "nix-grpc-daemon-mtls.service";
    wait_for_unit(unit);
    wait_for_open_port(50052);
    let store = cert_store("client");
    let main_pid = || query(MACHINE, &["systemctl", "show", "-P", "MainPID", unit]);
    let pid = main_pid();

    // Pool a connection first, then keep the daemon down long enough for an RPC to fail.
    succeed(&build_argv(&store, "/etc/hello.nix"));
    write_file(
        "/tmp/reconnect.nix",
        &drv_expr("reconnect-after-daemon-restart", "echo reconnected > $out"),
    );
    succeed(&[
        "systemctl",
        "stop",
        "nix-daemon.socket",
        "nix-daemon.service",
    ]);
    // A client that may retry for long: it is stopped once its RPC has
    // failed on the unavailable daemon.
    let down = "build-while-down";
    let mut argv = vec!["systemd-run", "--unit", down];
    argv.extend(build_argv(&store, "/tmp/reconnect.nix"));
    succeed(&argv);
    let lost = "local nix-daemon connection lost";
    retry(&[(MACHINE, down)], "the RPC reached the unavailable daemon", || {
        journal_count(MACHINE, down, lost) > 0
    });
    // Still running, or ended by itself with a failure: a stopped unit
    // would read as a success.
    let gone = ended(down);
    assert!(
        !gone || unit_result(MACHINE, down) != "success",
        "build succeeded with the daemon down"
    );
    run(&["systemctl", "stop", down]);
    succeed(&["systemctl", "start", "nix-daemon.socket"]);

    wait_until_succeeds(&["nix", "store", "info", "--store", "daemon"]);
    wait_until_succeeds(&build_argv(&store, "/tmp/reconnect.nix"));
    assert_eq!(
        pid,
        main_pid(),
        "the worker recovered only because it restarted"
    );
}

/// What a worker told a client's plan is present stays on it while the
/// client builds.
#[test]
fn an_input_the_plan_counted_present_stays_held() {
    const GATE: &str = "held-holdin[g]$";
    write_file(
        "/tmp/held.nix",
        r#"let
  mk = name: script: derivation {
    inherit name;
    system = builtins.currentSystem;
    builder = "/bin/sh";
    args = [ "-c" script ];
  };
in rec {
  input = mk "held-input" "echo input > $out";
  # The test ends the inner sh: a read of a pipe it also holds open for
  # writing, which never ends nor spins.
  gate = mk "held-gate" "/bin/sh -c ': | { exec 3<>/proc/self/fd/0; read x <&3; }' held-holding; echo gate > $out";
  consumer = mk "held-consumer" "echo ${input} ${gate} > $out";
}"#,
    );
    // Built by the node itself: no session holds it.
    let input = succeed(&["nix-build", "--no-out-link", "/tmp/held.nix", "-A", "input"]);
    let mut build = vec!["systemd-run", "--unit", "held"];
    build.extend(build_argv(STORE, "/tmp/held.nix"));
    build.push("consumer");
    succeed(&build);
    // The plan left the input out as present, and its consumer waits.
    retry(&[(MACHINE, "held")], "the gate builds", || {
        run(&["pgrep", "-f", GATE]).code == 0
    });
    fail(&["nix-store", "--delete", input.trim()]);

    run(&["pkill", "-f", GATE]);
    retry(&[], "held ended", || ended("held"));
    assert_eq!(
        unit_result(MACHINE, "held.service"),
        "success",
        "{}",
        journal(MACHINE, "held.service")
    );
}

/// The node has no niks3, so no cache can tell whether an input it cannot
/// get was lost: it names the input, and the client builds it. Here the
/// input goes after the client planned the build that needs it, as a
/// garbage collector would take it.
#[test]
fn an_input_deleted_after_the_plan_is_built_again() {
    let input = succeed(&["nix-build", "--no-out-link", "/etc/gc.nix", "-A", "input"])
        .trim()
        .to_string();
    let gate = ["pgrep", "-f", "gc-gate-holdin[g]$"];
    let built = std::thread::scope(|s| {
        let client = s.spawn(|| {
            run(
                &[
                    "nix",
                    "build",
                    "-L",
                    "--no-link",
                    "--store",
                    &format!("{STORE}&reschedule-retries=2"),
                    "--eval-store",
                    "local",
                    "-f",
                    "/etc/gc.nix",
                    "consumer",
                ],
            )
        });
        // The consumer waits for the gate: the client has planned, with the
        // input present.
        retry(&[], "the gate builds", || {
            client.is_finished() || run(&gate).code == 0
        });
        // The session that planned holds the input on a nix-daemon
        // connection of its own; that connection ends first, as at the
        // session's expiry. Each holder's exit is waited for as an event
        // (tail --pid), then the input is deleted once.
        succeed(&[
            "sh",
            "-c",
            r#"pids=; for f in $(grep -lF -e "$1" /nix/var/nix/temproots/* 2>/dev/null); do
  p=${f##*/}; [ "$(cat "/proc/$p/comm" 2>/dev/null)" = nix-daemon ] && kill -9 "$p" && pids="$pids $p"; done
for p in $pids; do timeout "$2" tail --pid="$p" -f /dev/null || exit; done"#,
            "sh",
            &input,
            &STEP_SECS.to_string(),
        ]);
        succeed(&["nix-store", "--delete", &input]);
        run(&["pkill", "-f", "gc-gate-holdin[g]$"]);
        client.join().expect("the client")
    });
    let log = built.stderr;
    assert_eq!(built.code, 0, "{log}");
    assert!(log.contains(&format!("farm lacks '{input}'")), "not built again:\n{log}");
    assert_eq!(log.matches("GC-INPUT-BUILT").count(), 1, "{log}");
    succeed(&["nix-store", "--verify-path", &input]);
}

#[test]
fn renewed_server_certificate_is_served_without_restart() {
    wait_for_unit("nix-grpc-daemon-mtls.service");
    wait_for_open_port(50052);
    let d = cert_dir();
    succeed(&[
        "bash",
        "-c",
        r#"cd "$1" &&
           openssl req -newkey rsa:2048 -nodes -keyout new.key -out new.csr -subj /CN=localhost 2>/dev/null &&
           openssl x509 -req -in new.csr -days 1 -CA ca.pem -CAkey ca.key -set_serial 0x$RANDOM \
             -extfile <(printf 'subjectAltName=DNS:localhost,DNS:renewed.example') -out new.pem &&
           mv new.key server.key && mv new.pem server.pem"#,
        "bash",
        &d,
    ]);
    retry(&[], "the server presents the renewed certificate", || {
        // s_client may exit non-zero because the server wants a client
        // certificate, so only the printed SANs count.
        let sans = succeed(&[
            "sh",
            "-c",
            "openssl s_client -connect localhost:50052 </dev/null 2>/dev/null \
             | openssl x509 -noout -ext subjectAltName || true",
        ]);
        sans.contains("renewed.example")
    });
    succeed(&[
        "nix",
        "store",
        "info",
        "--json",
        "--store",
        &cert_store("client"),
    ]);
}

/// Store paths the mTLS daemon's QueryPathInfos requests have named so far.
fn paths_asked() -> u64 {
    crate::harness::metrics(MACHINE, 9464)
        .iter()
        .find(|l| {
            l.starts_with("nix_grpc_paths_asked_total{") && l.contains(r#"method="QueryPathInfos""#)
        })
        .and_then(|l| l.split_whitespace().last()?.parse::<f64>().ok())
        .map_or(0, |n| n as u64)
}

#[test]
fn paths_named_in_query_path_infos_are_counted() {
    wait_for_unit("nix-grpc-daemon-mtls.service");
    wait_for_open_port(50052);
    let store = cert_store("client");
    let files: Vec<String> = (0..3).map(|i| format!("/tmp/asked{i}")).collect();
    random_files(&files, 64);
    let mut add = vec!["nix-store", "--add"];
    add.extend(files.iter().map(String::as_str));
    let added = succeed(&add);
    let paths: Vec<&str> = added.lines().collect();
    assert_eq!(paths.len(), 3);
    // An earlier test killed nix-daemon: let the daemon replace its lost
    // connection first, so that no request of the copy is repeated.
    wait_until_succeeds(&["nix", "path-info", "--store", &store, paths[0]]);
    let mut copy = vec![
        "nix",
        "copy",
        "--no-check-sigs",
        "--from",
        store.as_str(),
        "--to",
        "/root/asked",
    ];
    copy.extend(&paths);
    let before = paths_asked();
    succeed(&copy);
    // Each path once in the closure walk and once in topoSortPaths' prefetch,
    // however the walk batches its queries: the requests number 2 to 4.
    assert_eq!(paths_asked() - before, 6);
}

#[test]
fn default_client_cert_lookup() {
    wait_for_unit("nix-grpc-daemon-mtls.service");
    wait_for_open_port(50052);
    let d = cert_dir();
    succeed(&["install", "-d", "/var/lib/nix-grpc-store"]);
    succeed(&[
        "install",
        "-m",
        "0644",
        &format!("{d}/client.pem"),
        "/var/lib/nix-grpc-store/client.crt",
    ]);
    succeed(&[
        "install",
        "-m",
        "0600",
        &format!("{d}/client.key"),
        "/var/lib/nix-grpc-store/client.key",
    ]);
    let out = run(&[
        "nix",
        "store",
        "add",
        "--store",
        &anon_store(),
        "/etc/hello.nix",
    ]);
    succeed(&["rm", "-r", "/var/lib/nix-grpc-store"]);
    assert_eq!(out.code, 0, "{}", out.combined());
}

#[test]
fn sighup_does_not_end_the_daemon() {
    let unit = "nix-grpc-daemon-mtls.service";
    wait_for_unit(unit);
    wait_for_open_port(50052);
    let main_pid = || query(MACHINE, &["systemctl", "show", "-P", "MainPID", unit]);
    let pid = main_pid();
    succeed(&["systemctl", "kill", "--kill-whom=main", "-s", "HUP", unit]);
    succeed(&["nix", "store", "info", "--store", &cert_store("client")]);
    assert_eq!(main_pid(), pid, "{unit} restarted");
}

/// Two daemons that must not read max-jobs again: `strict` was started with
/// `--max-jobs`, `spiffe` is no builder (nixos-test.nix).
#[test]
fn sighup_rereads_nothing_with_max_jobs_or_without_a_builder() {
    let units = ["nix-grpc-daemon-strict.service", "nix-grpc-daemon-spiffe.service"];
    let state = |unit: &str| {
        (
            query(MACHINE, &["systemctl", "show", "-P", "MainPID", unit]),
            crate::harness::journal_count(MACHINE, unit, "event=max_jobs"),
        )
    };
    for unit in units {
        wait_for_unit(unit);
    }
    let before = units.map(|unit| state(unit));
    for unit in units {
        succeed(&["systemctl", "kill", "--kill-whom=main", "-s", "HUP", unit]);
    }
    // The serve loop looks at the signal once a second.
    sleep(3);
    assert_eq!(units.map(|unit| state(unit)), before, "a daemon restarted or read max-jobs again");
}

/// The worker marks every status its BuildDerivation handler returns
/// (src/build-answer.hh), so its client tells an answer from a stream that
/// broke (nixgrpc::buildGoesOn). Here one it refuses, a call in a protocol
/// it does not speak.
#[test]
fn a_worker_marks_its_build_answers() {
    let proto = env("NGS_PROTO");
    let out = run(
        &[
            "grpcurl",
            "-plaintext",
            "-v",
            "-import-path",
            &proto,
            "-proto",
            "nix_remote.proto",
            "-d",
            r#"{"protocol": 0}"#,
            "127.0.0.1:50051",
            "nix.remote.NixRemote/BuildDerivation",
        ],
    );
    let text = out.combined();
    assert!(
        text.contains("unsupported build protocol or mode"),
        "not the handler's answer: {text}"
    );
    assert!(text.contains("x-nix-answered: 1"), "the answer is not marked: {text}");
}

/// The relay nix-grpc-daemon-recorded reaches nix-daemon through outlives a
/// connection it could not pass on while nix-daemon was down, as the daemon's
/// own probe of nix-daemon makes during a restart.
#[test]
fn the_recorder_relays_again_once_nix_daemon_is_back() {
    let relay = "/run/nix-grpc-recorded/socket";
    wait_for_unit("nix-daemon-recorder.service");
    succeed(&["sh", "-c", "until test -S \"$1\"; do sleep 0.1; done", "sh", relay]);
    succeed(&["systemctl", "stop", "nix-daemon.socket", "nix-daemon.service"]);
    let store = format!("unix://{relay}");
    fail(&["nix", "store", "info", "--store", &store]);
    succeed(&["systemctl", "start", "nix-daemon.socket"]);
    succeed(&["nix", "store", "info", "--store", &store]);
    wait_for_unit("nix-grpc-daemon-recorded.service");
    write_file(
        "/tmp/recorder-after-refusal.nix",
        &drv_expr("recorder-after-refusal", "echo relayed > $out"),
    );
    succeed(&[
        "nix",
        "build",
        "--store",
        "grpc://127.0.0.1:50055?insecure=1",
        "--eval-store",
        "local",
        "--impure",
        "--no-link",
        "-f",
        "/tmp/recorder-after-refusal.nix",
    ]);
}
