use std::time::Instant;

use super::helpers::*;
use crate::harness::*;

fn probe(query: &str) -> String {
    let system = succeed(CLIENT, &["readlink", "-f", "/run/current-system"]);
    let o = run(
        CLIENT,
        &[
            "nix",
            "path-info",
            "--store",
            &format!("grpc://lb:50051?{query}"),
            system.trim(),
        ],
    );
    let out = o.combined();
    if o.code == 0 || out.contains("is not valid") {
        "ok".into()
    } else {
        out
    }
}

#[test]
fn balancer_auth_client_cert_token_nothing_unknown_cn() {
    farm_ready();
    let certs = certs();
    let aud = env("NGS_OIDC_AUDIENCE");
    assert_eq!(probe(&ci()), "ok");
    succeed(
        CLIENT,
        &[
            "sh",
            "-c",
            r#"curl -sfG "$@" > /root/dev.jwt && test -s /root/dev.jwt"#,
            "sh",
            "http://lb:8081/issue",
            "--data-urlencode",
            &format!("aud={aud}"),
            "--data-urlencode",
            "sub=dev:alice",
        ],
    );
    for (from, to) in [("foreign.pem", "client.crt"), ("foreign.key", "client.key")] {
        succeed(
            CLIENT,
            &[
                "install",
                "-D",
                &format!("{certs}/{from}"),
                &format!("/var/lib/nix-grpc-store/{to}"),
            ],
        );
    }
    let out = probe("token-file=/root/dev.jwt");
    succeed(CLIENT, &["rm", "-r", "/var/lib/nix-grpc-store"]);
    assert_eq!(out, "ok");
    let out = probe("");
    assert!(out.contains("client certificate or bearer token"), "{out}");
    let out = probe(&format!(
        "client-cert={certs}/stranger.pem&client-key={certs}/stranger.key"
    ));
    assert!(out.contains("no access rule matches 'stranger'"), "{out}");
}

#[test]
fn one_node_schedules_and_both_builders_hold_a_worker_session() {
    farm_ready();
    let ldr = leader();
    let opened = journal_matches(ldr, "nix-grpc-daemon", "event=worker_session_open").join("\n");
    assert!(
        opened.contains("cn=worker-1 ") && opened.contains("cn=oidc:mock:node:worker2 "),
        "worker sessions opened on the leader:\n{opened}"
    );
    assert_eq!(gauge(ldr, r#"nix_grpc_sched{kind="leader"}"#), 1);
    assert_eq!(gauge(standby(), r#"nix_grpc_sched{kind="leader"}"#), 0);
    let slots = gauge_sum(ldr, r#"kind="slots""#);
    assert!(slots >= 2, "{slots}");
    assert_eq!(gauge_sum(ldr, r#"kind="free""#), slots);
    assert_eq!(gauge_sum(ldr, r#"kind="queued""#), 0);
}

fn input_counts() -> (i64, i64) {
    WORKERS.into_iter().fold((0, 0), |(inputs, builds), w| {
        (
            inputs
                + gauge(w, r#"nix_grpc_build_inputs_total{state="local"}"#)
                + gauge(w, r#"nix_grpc_build_inputs_total{state="fetched"}"#),
            builds + gauge(w, "nix_grpc_build_input_seconds_count"),
        )
    })
}

#[test]
fn dag_build_is_scheduled_across_workers_and_lands_in_the_cache() {
    farm_ready();
    let (inputs0, builds0) = input_counts();
    let top = build(&envoy(), "t1", &[]);
    assert_eq!(holders(&top).len(), 1, "{:?}", holders(&top));
    fail(CLIENT, &["test", "-e", &top]);
    succeed(
        CLIENT,
        &[
            "nix",
            "copy",
            "--from",
            &env("NGS_NIKS3_URL"),
            "--no-check-sigs",
            &top,
        ],
    );
    let content = succeed(CLIENT, &["cat", &top]);
    assert!(content.contains("farm-top-t1"), "{top} holds: {content}");
    let (inputs1, builds1) = input_counts();
    assert!(inputs1 - inputs0 >= 2, "{inputs0} -> {inputs1}");
    assert_eq!(builds1 - builds0, 3);
}

#[test]
fn repeat_is_answered_from_the_cache_without_building() {
    farm_ready();
    let top = build(&envoy(), "cached1", &[]);
    for w in WORKERS {
        // The client's session still roots it on the builder: its link goes
        // and the nix-daemon connections (temp roots) end, as at the
        // session's expiry.
        let script = format!(
            "nix-store -q --roots {top} | grep -o '^/var/lib/nix-grpc-daemon/sessions/[^ ]*' | xargs -r rm; \
             nix-store -q --roots {top} | grep -o 'temp:[0-9]*' | cut -d: -f2; true"
        );
        let held = || -> Vec<String> { query(w, &["sh", "-c", &script]).split_whitespace().map(String::from).collect() };
        collect(w, &top, held, || format!("\n{}'s temp-root holders: {:?}", w.0, held()));
    }
    let (_, builds) = input_counts();
    build(&envoy(), "cached1", &[]);
    assert!(holders(&top).is_empty(), "{:?}", holders(&top));
    assert_eq!(input_counts().1, builds);
}

#[test]
fn inputs_already_in_the_cache_are_not_sent_to_the_scheduler() {
    farm_ready();
    build(&envoy(), "wants1", &[]);
    let wants = || journal_count(leader(), UNIT, "event=want ");
    let before = wants();
    build(&envoy(), "wants1", &["--argstr", "top", "wants1b"]);
    assert_eq!(wants() - before, 1);
}

#[test]
fn two_clients_wanting_the_same_drv_build_it_once() {
    farm_ready();
    let before = attached();
    spawn_build("dedup1", "dedup");
    wait_building("dedup1");
    spawn_build("dedup2", "dedup");
    wait_attached(before);
    release_slow();
    wait_unit_done("dedup1 dedup2");
    for unit in ["dedup1", "dedup2"] {
        assert_unit_success(unit);
    }
    let mut ids: Vec<Vec<String>> = WORKERS
        .into_iter()
        .map(|w| {
            journal_matches(w, UNIT, "method=BuildDerivation.*slow-dedup")
                .iter()
                .filter_map(|l| l.split_whitespace().find(|t| t.starts_with("assign_id=")))
                .map(String::from)
                .collect()
        })
        .collect();
    ids.sort_by_key(Vec::len);
    let (idle, busy) = (&ids[0], &ids[1]);
    assert!(
        idle.is_empty() && busy.len() == 2 && busy[0] == busy[1],
        "{ids:?}"
    );
    assert_eq!(attached() - before, 1);
}

/// A client attached to a build that ran with other limits takes its outputs,
/// valid whatever limits built them, and does not ask the scheduler again.
#[test]
fn a_client_with_other_limits_takes_the_outputs_of_the_build_it_attached_to() {
    farm_ready();
    let before = attached();
    spawn_build("limits1", "limits");
    wait_building("limits1");
    let (store, slow) = (envoy(), expr("SLOW"));
    let mut other = vec!["systemd-run", "--unit", "limits2", "nix", "build"];
    other.extend_from_slice(&["--store", &store, "--eval-store", "auto", "-f", &slow]);
    other.extend_from_slice(&["--argstr", "tag", "limits", "--max-silent-time", "1200"]);
    succeed(CLIENT, &other);
    retry(&[(CLIENT, "limits2")], "the second client attached", || {
        attached() > before
    });
    release_slow();
    wait_unit_done("limits1 limits2");
    for unit in ["limits1", "limits2"] {
        assert_unit_success(unit);
        assert_no_journal(CLIENT, unit, "asking the scheduler again");
    }
    assert_eq!(attached() - before, 1);
}

#[test]
fn a_draining_builder_lets_a_client_attach_to_the_build_it_runs() {
    farm_ready();
    spawn_build("da1", "drain-attach");
    wait_building("da1");
    let busy = building()[0];
    let draining = "event=draining";
    let before = journal_count(busy, UNIT, draining);
    succeed(
        busy,
        &["systemctl", "stop", "--no-block", "nix-grpc-daemon.service"],
    );
    wait_journal_above(busy, UNIT, draining, before, &[UNIT]);
    // The scheduler sends whoever wants the drv to the worker that runs it,
    // draining or not. Like a client whose stream to it broke.
    let attached = events(busy, "attached");
    spawn_build("da2", "drain-attach");
    retry(&[(CLIENT, "da2")], "the second client attached", || {
        events(busy, "attached") > attached
    });
    release_slow();
    wait_unit_done("da1 da2");
    for unit in ["da1", "da2"] {
        assert_unit_success(unit);
    }
    // Before, the worker answered "worker draining" until reschedule-retries ran out.
    assert_no_journal(CLIENT, "da2", "asking the scheduler again");
    restart_daemon(busy);
}

#[test]
fn timeout_and_max_silent_time_reach_the_builder() {
    farm_ready();
    let before = failures("TimedOut");
    // Side by side, each on its own worker.
    std::thread::scope(|s| {
        for (flag, tag) in [("--timeout", "tmot"), ("--max-silent-time", "tmom")] {
            s.spawn(move || {
                let t0 = Instant::now();
                let o = run(
                    CLIENT,
                    &[
                        "nix",
                        "build",
                        "--store",
                        &envoy(),
                        "--eval-store",
                        "auto",
                        "-f",
                        &expr("SLOW"),
                        "--argstr",
                        "tag",
                        tag,
                        flag,
                        "5",
                    ],
                );
                let out = o.combined();
                assert!(
                    o.code != 0 && out.contains("timed out") && t0.elapsed().as_secs() < 60,
                    "{flag} {} {out}",
                    o.code
                );
            });
        }
    });
    assert!(building().is_empty());
    assert_eq!(failures("TimedOut") - before, 2);
}

#[test]
fn a_failing_build_is_counted_with_its_own_reason() {
    farm_ready();
    let failed = || failures("PermanentFailure");
    let build_failed = || {
        WORKERS
            .into_iter()
            .map(|w| events(w, "build_failed"))
            .sum::<i64>()
    };
    let (before, events_before) = (failed(), build_failed());
    let o = run(
        CLIENT,
        &[
            "nix",
            "build",
            "-L",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "-f",
            &expr("FAIL"),
            "--argstr",
            "tag",
            "boom",
        ],
    );
    assert!(
        o.code != 0 && o.combined().contains("BOOM-boom"),
        "{}",
        o.combined()
    );
    assert_eq!(failed() - before, 1);
    assert_eq!(build_failed() - events_before, 1);
}

#[test]
fn the_first_client_leaving_does_not_fail_the_second() {
    farm_ready();
    let before = attached();
    spawn_build("share1", "share");
    wait_building("share1");
    spawn_build("share2", "share");
    wait_attached(before);
    succeed(CLIENT, &["systemctl", "kill", "-s", "INT", "share1"]);
    wait_unit_done("share1");
    wait_building("share2");
    release_slow();
    wait_unit_done("share2");
    assert_unit_success("share2");
}

#[test]
fn upload_whose_reference_the_worker_lacks_is_completed_from_the_cache() {
    farm_ready();
    let dep = expr("DEP");
    let sys = system();
    let nix_build = |attr: &str| {
        succeed(
            CLIENT,
            &[
                "nix-build",
                "--no-out-link",
                &dep,
                "-A",
                attr,
                "--argstr",
                "tag",
                "viacache",
            ],
        )
        .trim()
        .to_string()
    };
    let (rf, referrer) = (nix_build("input"), nix_build("referrer"));
    succeed(
        CLIENT,
        &[
            "sh",
            "-c",
            r#"nix-store --export "$1" > /tmp/shared/ref.closure"#,
            "sh",
            &rf,
        ],
    );
    succeed(
        WORKER1,
        &["sh", "-c", "nix-store --import < /tmp/shared/ref.closure"],
    );
    succeed(WORKER2, &["systemctl", "stop", "nix-grpc-daemon.service"]);
    wait_members(&sys, &[WORKER1]);
    succeed(CLIENT, &["nix", "path-info", "--store", &envoy(), &rf]);
    fail(WORKER2, &["test", "-e", &rf]);
    succeed(WORKER2, &["systemctl", "start", "nix-grpc-daemon.service"]);
    succeed(WORKER1, &["systemctl", "stop", "nix-grpc-daemon.service"]);
    wait_members(&sys, &[WORKER2]);
    succeed(
        CLIENT,
        &[
            "nix",
            "copy",
            "--no-check-sigs",
            "--to",
            &envoy(),
            &referrer,
        ],
    );
    succeed(WORKER2, &["test", "-e", &rf]);
    succeed(WORKER2, &["test", "-e", &referrer]);
    succeed(WORKER1, &["systemctl", "start", "nix-grpc-daemon.service"]);
    wait_members(&sys, &WORKERS);
}

/// A recovery that throws fails its job, not the whole client. The cache
/// lost the output of a fixed-output producer whose input is floating
/// content-addressed, which recover() cannot turn into a job.
#[test]
fn a_recovery_that_throws_fails_only_its_job() {
    farm_ready();
    let tag = "recoverthrows";
    let fixed = succeed(
        CLIENT,
        &[
            "sh",
            "-c",
            r#"set -e
d=$(mktemp -d)
echo fixed > "$d/fod-on-ca"
nix-store --add-fixed sha256 "$d/fod-on-ca""#,
        ],
    )
    .trim()
    .to_string();
    succeed(
        CLIENT,
        &["nix", "copy", "--no-check-sigs", "--to", &direct(WORKER1), &fixed],
    );
    succeed(CLIENT, &["nix-store", "--delete", &fixed]);
    succeed(WORKER1, &["nix-store", "--delete", &fixed]);
    lose_nar(&fixed);
    let file = format!("/root/{tag}.nix");
    write_file(
        CLIENT,
        &file,
        &format!(
            r#"let
  system = builtins.currentSystem;
  floating = derivation {{
    name = "floating-ca";
    inherit system;
    builder = "/bin/sh";
    args = [ "-c" "echo ca > $out" ];
    __contentAddressed = true;
    outputHashMode = "recursive";
    outputHashAlgo = "sha256";
  }};
  producer = derivation {{
    name = "fod-on-ca";
    inherit system;
    builder = "/bin/sh";
    args = [ "-c" "read x < ${{floating}}; echo fixed > $out" ];
    outputHashMode = "flat";
    outputHash = "sha256-DDBxQY5jVuYUiYyE7QZMqV6IVRvAgRtTS98ZUuza5TQ=";
  }};
in
{{
  requester = derivation {{
    name = "uses-fod-on-ca";
    inherit system;
    builder = "/bin/sh";
    args = [ "-c" "read x < ${{producer}}; echo $x > $out" ];
  }};
  other = derivation {{
    name = "{tag}-other";
    inherit system;
    builder = "/bin/sh";
    args = [ "-c" "echo {tag} > $out" ];
  }};
}}"#
        ),
    );
    let out = fail(
        CLIENT,
        &[
            "nix",
            "build",
            "--no-link",
            "--keep-going",
            "--extra-experimental-features",
            "ca-derivations",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "-f",
            &file,
            "requester",
            "other",
        ],
    );
    assert!(out.contains("has no statically known path"), "{out}");
    assert!(!out.contains("Nix crashed"), "{out}");
    let other = succeed(CLIENT, &["nix", "eval", "--raw", "-f", &file, "other.outPath"]);
    succeed(CLIENT, &["nix", "path-info", "--store", &envoy(), other.trim()]);
}

/// Two builds of a path that does not build reproducibly: the farm serves
/// the one the cache published, also from the builder that lost.
#[test]
fn a_builder_serves_the_build_the_cache_published() {
    farm_ready();
    let slow = expr("SLOW");
    let args = ["-f", &slow, "--argstr", "tag", "twice", "--arg", "unique", "true"];
    let mut farm = vec!["systemd-run", "--unit", "twice", "nix", "build", "--store"];
    let store = envoy();
    farm.extend_from_slice(&[&store, "--eval-store", "auto"]);
    farm.extend_from_slice(&args);
    succeed(CLIENT, &farm);
    wait_building("twice");
    let loser = building()[0];
    let winner = if loser == WORKER1 { WORKER2 } else { WORKER1 };

    // The same derivation, built and pushed on the other node behind the farm's back.
    let mut inst = vec!["nix-instantiate"];
    inst.extend_from_slice(&args[1..]);
    let drv = succeed(CLIENT, &inst).trim().to_string();
    let script = format!("nix-store --export $(nix-store -qR {drv}) > /tmp/shared/twice.closure");
    succeed(CLIENT, &["sh", "-c", &script]);
    succeed(winner, &["sh", "-c", "nix-store --import < /tmp/shared/twice.closure"]);
    succeed(
        winner,
        &["systemd-run", "--unit", "twice-local", "nix-store", "--realise", &drv],
    );
    wait_until_succeeds(winner, BUILDER);
    run(winner, &["pkill", "-f", BUILDER[2]]);
    wait_until_succeeds(
        winner,
        &["sh", "-c", "systemctl is-active twice-local | grep -qxE 'inactive|failed'"],
    );
    let mut eval = vec!["nix", "eval", "--raw"];
    eval.extend_from_slice(&args);
    eval.push("outPath");
    let out = succeed(CLIENT, &eval);
    let push = format!("{} {out}", env("NGS_NIKS3_PUSH"));
    succeed(winner, &["sh", "-c", &push]);

    run(loser, &["pkill", "-f", BUILDER[2]]);
    wait_unit_done("twice");
    assert_unit_success("twice");
    let hash = |w| succeed(w, &["nix-store", "--query", "--hash", &out]);
    assert_eq!(hash(loser), hash(winner), "{} kept its own build", loser.0);
}

/// A client that leaves while its finished build is being uploaded does not
/// waste the build: the next one finds it in the cache.
#[test]
fn a_finished_build_is_published_after_its_client_left() {
    farm_ready();
    // Uploads to garage hang, niks3 itself stays reachable.
    fn block(op: &str) {
        for ipt in ["iptables", "ip6tables"] {
            succeed(
                LB,
                &[ipt, op, "INPUT", "-i", "eth1", "-p", "tcp", "--dport", "9000", "-j", "DROP"],
            );
        }
    }
    struct Unblock;
    impl Drop for Unblock {
        fn drop(&mut self) {
            block("-D");
        }
    }
    let built = || WORKERS.into_iter().map(|w| events(w, "built")).sum::<i64>();
    let before = built();
    spawn_build("left", "left");
    wait_building("left");
    block("-I");
    let unblock = Unblock;
    release_slow();
    retry(&[(CLIENT, "left")], "the build finished", || built() > before);
    succeed(CLIENT, &["systemctl", "stop", "left"]);
    // Longer than a builder takes to notice that its client is gone.
    sleep(5);
    drop(unblock);
    let out = succeed(
        CLIENT,
        &["nix", "eval", "--raw", "-f", &expr("SLOW"), "--argstr", "tag", "left", "outPath"],
    );
    let cache = env("NGS_NIKS3_URL");
    // An early miss must not be remembered.
    let fresh = ["--option", "narinfo-cache-negative-ttl", "0"];
    let mut query = vec!["nix", "path-info", "--store", &cache, &out];
    query.extend(fresh);
    wait_until_succeeds(CLIENT, &query);
}

/// Uploads a new path straight to `w`, so that it publishes. It runs from
/// guards, where a panic would abort, so its status is not checked.
fn republish(w: Node) {
    let _ = run(
        CLIENT,
        &[
            "sh",
            "-c",
            r#"date +%s%N > /tmp/republish && nix copy --no-check-sigs --to "$1" "$(nix-store --add /tmp/republish)""#,
            "sh",
            &direct(w),
        ],
    );
}

/// When niks3 can't take a build's outputs, the build fails with the upload
/// error instead of being rebuilt on the other worker.
#[test]
fn a_failed_upload_fails_the_build_instead_of_rebuilding_it() {
    farm_ready();
    let built = || WORKERS.into_iter().map(|w| events(w, "built")).sum::<i64>();
    let before = built();
    let failed = || WORKERS.into_iter().map(|w| events(w, "publish_failed")).sum::<i64>();
    let failed_before = failed();
    // Fail worker uploads to garage once the inputs are in, niks3 keeps
    // serving narinfos over lo. tcp-reset also breaks niks3 push's
    // kept-alive connection, which a plain REJECT would leave hanging.
    fn block(op: &str) {
        for ipt in ["iptables", "ip6tables"] {
            succeed(
                LB,
                &[ipt, op, "INPUT", "-i", "eth1", "-p", "tcp", "--dport", "9000", "-j", "REJECT", "--reject-with", "tcp-reset"],
            );
        }
    }
    struct Unblock;
    impl Drop for Unblock {
        fn drop(&mut self) {
            block("-D");
            // A worker whose publish failed is kept out of the way until
            // one works there again.
            for w in WORKERS {
                republish(w);
            }
        }
    }
    spawn_build("pubdown", "pubdown");
    wait_building("pubdown");
    block("-I");
    let unblock = Unblock;
    release_slow();
    wait_unit_done("pubdown");
    drop(unblock);
    retry(&[], "scheduler settled", settled);
    let log = journal(CLIENT, "pubdown");
    assert_ne!(unit_result(CLIENT, "pubdown"), "success", "{log}");
    assert!(log.contains("publish failed"), "{log}");
    assert_eq!(built() - before, 1, "{log}");
    assert_eq!(failed() - failed_before, 1, "{log}");
}

/// Empties `broken`'s niks3 token and fails an upload there, until the
/// scheduler and the balancer keep it out of the way. Dropping the result
/// restores the token and republishes.
fn stop_publishing(broken: Node) -> Restore {
    let sys = system();
    let token = succeed(broken, &["sh", "-c", "ls /nix/store/*-niks3-token"])
        .trim()
        .to_string();
    succeed(
        broken,
        &[
            "sh",
            "-c",
            // The next push starts afresh and reads it. pushFlags come
            // between `push` and `--stdin`; the daemon's own command line
            // names `niks3 push` but not `--stdin`.
            r#": > /tmp/empty-token && mount --bind /tmp/empty-token "$1" && { pkill -f 'push .*--[s]tdin' || true; }"#,
            "sh",
            &token,
        ],
    );
    // Later tests need the token and the builder back, also when this one
    // fails: an upload that publishes brings it back.
    let mounted = Restore(broken, token);
    let path = succeed(CLIENT, &["sh", "-c", "echo nopub > /tmp/nopub && nix-store --add /tmp/nopub"])
        .trim()
        .to_string();
    let failing = || journal_count(leader(), UNIT, "event=publish_failing worker=");
    let before = failing();
    // The client retries a failed publish for as long as it is let: until
    // the scheduler has heard of it, then it is stopped.
    let copy = "nopub-copy";
    let to = direct(broken);
    // --collect: two tests stop a copy of this name, which then failed.
    let argv = ["systemd-run", "--collect", "--unit", copy, "nix", "copy", "--no-check-sigs", "--to", &to, &path];
    succeed(CLIENT, &argv);
    retry(&[(CLIENT, copy)], "the scheduler hears that the builder cannot publish", || {
        failing() > before
    });
    succeed(CLIENT, &["systemctl", "stop", copy]);
    retry(&[], "the balancer sends the builder nothing", || !members(&sys).contains(&broken));
    mounted
}

struct Restore(Node, String);

impl Restore {
    /// Gives the builder its token back, telling it nothing.
    fn unmount(&self) {
        succeed(self.0, &["umount", &self.1]);
    }
}

impl Drop for Restore {
    fn drop(&mut self) {
        let _ = run(self.0, &["sh", "-c", r#"! mountpoint -q "$1" || umount "$1""#, "sh", &self.1]);
        republish(self.0);
    }
}

/// Builds one derivation through the balancer. A client that builds several
/// in a row asks for the next while the builder's Done for the one before
/// may still be on its way to the scheduler.
fn build_alone(tag: &str) {
    succeed(
        CLIENT,
        &["nix", "build", "--no-link", "--store", &envoy(), "--eval-store", "auto", "-f", &expr("DEP"), "input", "--argstr", "tag", tag],
    );
}

/// A builder whose publishes fail, here for an empty niks3 token, gets
/// builds only while no other has a slot, and nothing else from the
/// balancer, until a publish works there again.
#[test]
fn a_builder_that_cannot_publish_gets_no_work_while_another_can_take_it() {
    farm_ready();
    let sys = system();
    let broken = standby();
    let mounted = stop_publishing(broken);
    let built = || events(broken, "built");
    let built_before = built();
    build_alone("nopub");
    drop(mounted);
    assert_eq!(built() - built_before, 0, "the build went to the builder that cannot publish");
    wait_members(&sys, &WORKERS);
    retry(&[], "scheduler settled", settled);
}

/// `w` offers one slot more, until dropped. Its nix.conf includes the file
/// written here (farm.nix).
struct ExtraSlot(Node);

impl ExtraSlot {
    const CONF: &'static str = "/run/nix-max-jobs.conf";
    const HUP: &'static [&'static str] = &["systemctl", "kill", "--kill-whom=main", "--signal=SIGHUP", UNIT];

    fn new(w: Node) -> Self {
        let slots = gauge(w, "nix_grpc_build_slots");
        let guard = ExtraSlot(w);
        write_file(w, Self::CONF, &format!("max-jobs = {}", slots + 1));
        succeed(w, Self::HUP);
        guard
    }
}

impl Drop for ExtraSlot {
    fn drop(&mut self) {
        run(self.0, &["rm", "-f", Self::CONF]);
        run(self.0, Self::HUP);
    }
}

/// Only a publish tells a builder that publishing works again, and it gets
/// no build while the other one has a slot: under low load it stays out of
/// the way, however long. Once the other is full, the next build goes to it,
/// and its publish brings it back.
#[test]
fn a_builder_that_can_publish_again_gets_a_build_once_the_other_is_full() {
    farm_ready();
    let sys = system();
    let broken = standby();
    let other = leader();
    let mounted = stop_publishing(broken);
    mounted.unmount();
    // A query for a path the builder lacks publishes nothing: it is no news.
    let absent = succeed(CLIENT, &["sh", "-c", "echo absent > /tmp/absent && nix-store --add /tmp/absent"]);
    let asked = run(CLIENT, &["nix-store", "--store", &direct(broken), "--check-validity", absent.trim()]);
    assert!(asked.combined().contains("is not valid"), "{}", asked.combined());
    // The scheduler takes a builder's messages in order: once it has heard of
    // the extra slot, it has heard all that the query made the builder say.
    let counted = || gauge_sum(other, r#"kind="slots""#);
    let all = counted();
    let extra = ExtraSlot::new(broken);
    retry(&[], "the scheduler hears of the extra slot", || counted() > all);
    drop(extra);
    retry(&[], "the scheduler counts the builder's slots again", || counted() == all);
    let built = || events(broken, "built");
    let built_before = built();
    // The scheduler counts a Done when it takes it, before it takes the next
    // request: each build is asked for once the other has its slot back.
    let done = || events(other, "done_BUILT");
    for i in 0..3 {
        let before = done();
        build_alone(&format!("idle{i}"));
        retry(&[], "the scheduler takes the builder's Done", || done() > before);
    }
    assert_eq!(built() - built_before, 0, "a build went to the builder while the other had a slot");
    assert!(!members(&sys).contains(&broken), "the builder is back without a publish");
    let slots = gauge(other, "nix_grpc_build_slots");
    let tags = (0..=slots).map(|i| format!("\"full{i}\"")).collect::<Vec<_>>().join(" ");
    let burst = format!("map (tag: import {} {{ inherit tag; }}) [ {tags} ]", expr("SLOW"));
    succeed(
        CLIENT,
        &["systemd-run", "--unit", "full", "nix", "build", "--store", &envoy(), "--eval-store", "auto", "--impure", "--expr", &burst],
    );
    retry(&[(CLIENT, "full")], "the builder takes the build the other has no slot for", || {
        building().contains(&broken)
    });
    release_until_done("full");
    assert_unit_success("full");
    assert_eq!(built() - built_before, 1);
    retry(&[], "its publish brings the builder back", || members(&sys).contains(&broken));
    drop(mounted);
    retry(&[], "scheduler settled", settled);
}

#[test]
fn interrupting_the_client_stops_the_build_on_the_worker() {
    farm_ready();
    spawn_build("intr", "intr");
    wait_building("intr");
    // The scheduler's line for the build's end, and for its revoke.
    let done = "slow-intr.*outcome=";
    let cancelled = || journal_count(leader(), UNIT, "slow-intr.*outcome=CANCELLED");
    let (done0, cancelled0) = (journal_count(leader(), UNIT, done), cancelled());
    succeed(CLIENT, &["systemctl", "kill", "-s", "INT", "intr"]);
    // Not cancelled: the scheduler holds the build for a minute
    // (Core::holdMs) as a client's that left, then revokes it: the slow
    // build never ends by itself (tests/farm.nix), so the revoke ends it,
    // and the scheduler logs how.
    sleep(10);
    assert!(!building().is_empty(), "the interrupt ended the build: a Cancel reached the scheduler");
    wait_journal_above(leader(), UNIT, done, done0, &[]);
    assert!(cancelled() > cancelled0, "the build ended by itself, not by the scheduler's revoke");
}

#[test]
fn a_client_interrupted_while_its_build_waits_for_a_worker_leaves() {
    farm_ready();
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "idle",
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "-f",
            &expr("JOB"),
            "--argstr",
            "tag",
            "idle",
            "--arg",
            "features",
            r#"["gpu"]"#,
        ],
    );
    // A client that does not leave must not stay for the next test.
    struct Stop;
    impl Drop for Stop {
        fn drop(&mut self) {
            run(CLIENT, &["systemctl", "stop", "idle"]);
        }
    }
    let _stop = Stop;
    // No worker offers the feature: the build waits at the scheduler and no
    // call of the client runs.
    let unplaceable = format!(
        r#"nix_grpc_sched_system{{features="gpu",kind="unplaceable",system="{}"}}"#,
        system()
    );
    retry(&[(CLIENT, "idle")], "one unplaceable build", || {
        gauge(leader(), &unplaceable) == 1
    });
    succeed(CLIENT, &["systemctl", "kill", "-s", "INT", "idle"]);
    wait_unit_done("idle");
    retry(&[], "no unplaceable build", || {
        gauge(leader(), &unplaceable) == 0
    });
}

#[test]
fn queue_gauges_show_a_burst_while_every_build_blocks() {
    farm_ready();
    let sys = system();
    let queued = || gauge_sum(leader(), r#"kind="queued""#);
    let slots = gauge_sum(leader(), r#"kind="slots""#);
    let tags = (0..slots + 2)
        .map(|i| format!("\"q{i}\""))
        .collect::<Vec<_>>()
        .join(" ");
    let burst = format!(
        "map (tag: import {} {{ inherit tag; }}) [ {tags} ]",
        expr("SLOW")
    );
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "burst",
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "--impure",
            "--expr",
            &burst,
        ],
    );
    // The Wants arrive within a second and nothing else happens until a build
    // ends, so only the trailing export can show the queue.
    retry(&[(CLIENT, "burst")], "two builds queued", || queued() == 2);
    release_until_done("burst");
    assert_unit_success("burst");
    retry(&[], "queue empty", || queued() == 0);
    let waits = gauge(
        leader(),
        &format!(r#"nix_grpc_queue_seconds_count{{system="{sys}"}}"#),
    );
    assert!(waits >= slots + 2, "{waits}");
}

/// A builder the balancer cannot connect to still holds its session with
/// the scheduler and is given builds. The client hands each one back, and
/// that first bounce off the builder costs none of `reschedule-retries`.
#[test]
fn a_builder_the_balancer_cannot_reach_hands_its_builds_to_another() {
    farm_ready();
    let sys = system();
    let ldr = leader();
    let cut = standby();
    fn reject(node: Node, op: &str) {
        succeed(
            node,
            &["iptables", op, "INPUT", "-p", "tcp", "-s", "lb", "--dport", "50051", "-j", "REJECT", "--reject-with", "tcp-reset"],
        );
    }
    struct Accept(Node);
    impl Drop for Accept {
        fn drop(&mut self) {
            reject(self.0, "-D");
        }
    }
    reject(cut, "-I");
    let accept = Accept(cut);
    retry(&[], "the balancer lost the builder", || unhealthy(&sys).contains(&cut));
    // Slow builds only the leader offers (its feature) take all its slots,
    // one more waits: the build below can only be placed on `cut` first.
    // No `$` or `%`: systemd-run expands both in the command line.
    let feature = if ldr == WORKER1 { "vip" } else { "w2" };
    let fill = format!(
        r#"map (i: derivation {{ name = "unreach-fill-" + toString i; system = builtins.currentSystem; requiredSystemFeatures = [ "{feature}" ]; builder = "/bin/sh"; args = [ "-c" ("/bin/sh -c ': | {{ exec 3<>/proc/self/fd/0; read x <&3; }}' slow-holding; echo " + toString i + " > " + builtins.placeholder "out") ]; }}) (builtins.genList (i: i) {n})"#,
        n = gauge_sum(ldr, r#"kind="slots""#) + 1
    );
    let farm = |unit: &str, store: &str, e: &str| {
        succeed(
            CLIENT,
            &["systemd-run", "--unit", unit, "nix", "build", "--no-link", "--store", store, "--eval-store", "auto", "--impure", "--expr", e],
        );
    };
    farm("unreach-fill", &envoy(), &fill);
    retry(&[(CLIENT, "unreach-fill")], "the leader's slots are taken", || gauge_sum(ldr, r#"kind="queued""#) >= 1);
    let refused = events(ldr, "refused");
    farm(
        "unreach",
        &format!("{}&reschedule-retries=0", envoy()),
        &format!(r#"import {} {{ tag = "unreach"; }}"#, expr("JOB")),
    );
    // Nothing frees the leader before the client has handed the build back,
    // or given up.
    retry(&[], "the build bounced off the builder", || {
        events(ldr, "refused") > refused || run(CLIENT, &["systemctl", "is-active", "-q", "unreach"]).code != 0
    });
    release_until_done("unreach");
    release_until_done("unreach-fill");
    drop(accept);
    assert_unit_success("unreach");
    assert!(events(ldr, "refused") > refused);
    assert_unit_success("unreach-fill");
    wait_members(&sys, &WORKERS);
    retry(&[], "scheduler settled", settled);
}

fn has_vip_build_info(line: &str) -> bool {
    line.starts_with("nix_grpc_build_info{")
        && line.ends_with("} 1")
        && line.contains(r#"worker="node-a""#)
        && line
            .split_once(r#"features=""#)
            .is_some_and(|(_, rest)| rest.split('"').next().unwrap_or("").contains("vip"))
}

#[test]
fn required_system_features_are_placed_or_refused() {
    farm_ready();
    // A builder offers its `system-features`, and what its experimental
    // features add to them (docs/farm.md).
    let mut offered = Vec::new();
    for w in WORKERS {
        let mut set = succeed(w, &["nix", "config", "show", "system-features"])
            .split_whitespace()
            .map(String::from)
            .collect::<std::collections::BTreeSet<_>>();
        let xp = succeed(w, &["nix", "config", "show", "experimental-features"]);
        for (feature, adds) in [
            ("ca-derivations", "ca-derivations"),
            ("recursive-nix", "recursive-nix"),
            ("dynamic-derivations", "builder-rpc-v0"),
        ] {
            if xp.split_whitespace().any(|f| f == feature) {
                set.insert(adds.to_string());
            }
        }
        offered.extend(set);
    }
    offered.sort();
    offered.dedup();
    let job = expr("JOB");
    let vip = format!(
        r#"map (tag: import {job} {{ inherit tag; features = ["vip"]; }}) ["f1" "f2" "f3"]"#
    );
    let o = run(
        CLIENT,
        &[
            "nix",
            "build",
            "-L",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "--expr",
            &vip,
            "--impure",
        ],
    );
    assert_eq!(o.code, 0, "{}", o.combined());
    let out = o.combined();
    assert!(out.contains("node-a: building "), "{out}");
    assert!(
        out.lines()
            .filter(|l| l.contains(": building"))
            .all(|l| l.contains("node-a")),
        "{out}"
    );
    assert!(
        worker_metrics(WORKER1)
            .iter()
            .any(|l| has_vip_build_info(l))
    );

    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "gpu",
            "nix",
            "build",
            "-L",
            "--store",
            &format!("{}&restart-grace=5", envoy()),
            "--eval-store",
            "auto",
            "-f",
            &job,
            "--argstr",
            "tag",
            "f5",
            "--arg",
            "features",
            r#"["gpu"]"#,
        ],
    );
    let unplaceable = format!(
        r#"nix_grpc_sched_system{{features="gpu",kind="unplaceable",system="{}"}}"#,
        system()
    );
    retry(&[(CLIENT, "gpu")], "one unplaceable build", || {
        gauge(leader(), &unplaceable) == 1
    });
    retry(&[(CLIENT, "gpu")], "gpu build failed", || {
        unit_result(CLIENT, "gpu") == "exit-code"
    });
    let out = query(CLIENT, &["journalctl", "-u", "gpu", "-o", "cat"]);
    assert!(out.contains("features {gpu}"), "{out}");
    let why = format!("features {{gpu}}, the workers offer {{{}}}", offered.join(","));
    assert!(out.contains(&why), "{out}");
    retry(&[], "no unplaceable build", || {
        gauge(leader(), &unplaceable) == 0
    });
}

/// A worker short of bytes drains, and so does one whose store takes no new
/// file though it has bytes to spare.
#[test]
fn low_disk_drains_a_worker_and_builds_go_to_the_other() {
    // What fills worker1 goes, also when the test fails.
    struct Fill(&'static str);
    impl Drop for Fill {
        fn drop(&mut self) {
            run(WORKER1, &["rm", "-rf", self.0]);
        }
    }
    farm_ready();
    let count = |p: &str| journal_count(WORKER1, UNIT, p);
    let (down, up) = (
        "event=unhealthy reason=low_disk",
        "event=healthy reason=low_disk",
    );
    let slots = || gauge_sum(leader(), r#"kind="slots""#);
    let slots0 = slots();
    let bytes = || {
        let avail = succeed(WORKER1, &["df", "--output=avail", "-B1", "/nix/store"]);
        let avail: u64 = avail.lines().last().unwrap().trim().parse().unwrap();
        let size = (avail - 100 * 1024 * 1024).to_string();
        succeed(WORKER1, &["fallocate", "-l", &size, "/nix/.rw-store/fill"]);
    };
    let inodes = || use_up_inodes(WORKER1);
    let shortages: [(&str, &'static str, &dyn Fn()); 2] =
        [("drain", "/nix/.rw-store/fill", &bytes), ("drain-inodes", NO_INODES, &inodes)];
    for (tag, fill, shorten) in shortages {
        let (down0, up0) = (count(down), count(up));
        let filled = Fill(fill);
        shorten();
        wait_journal_above(WORKER1, UNIT, down, down0, &[]);
        let top = build(&envoy(), tag, &[]);
        assert_eq!(holders(&top), [WORKER2]);
        drop(filled);
        wait_journal_above(WORKER1, UNIT, up, up0, &[]);
        // The scheduler hears of it a moment after the worker logs it.
        retry(&[], "the scheduler counts the worker's slots again", || slots() == slots0);
    }
}

/// Worker2's build logs go to a directory that takes no new file, while its
/// store has room.
struct NoLogDir;

impl NoLogDir {
    fn new() -> Self {
        let cmd = "mkdir -p /nix/var/log/nix/drvs && mount -t tmpfs -o nr_inodes=1 nolog /nix/var/log/nix/drvs";
        succeed(WORKER2, &["sh", "-c", cmd]);
        let guard = NoLogDir;
        let out = fail(WORKER2, &["mkdir", "/nix/var/log/nix/drvs/probe"]);
        assert!(out.contains("No space left on device"), "{out}");
        guard
    }
}

impl Drop for NoLogDir {
    fn drop(&mut self) {
        run(WORKER2, &["umount", "-l", "/nix/var/log/nix/drvs"]);
    }
}

/// Worker2's store takes no new file while it has bytes to spare, nor do its
/// temp roots and the directory of its substituter lookups, which share the
/// store's disk. It has no `minFree`, so it does not drain.
struct NoInodes;

const NO_INODES: &str = "/nix/.rw-store/noinodes";

/// Empty files use up the free inodes of the disk under `w`'s store; the last
/// ones fail once none are left.
fn use_up_inodes(w: Node) {
    let fill = r#"mkdir "$1" && cd "$1" && seq "$(stat -f -c %d /nix/.rw-store)" | xargs touch 2>/dev/null; true"#;
    succeed(w, &["sh", "-c", fill, "sh", NO_INODES]);
}

impl NoInodes {
    fn new() -> Self {
        use_up_inodes(WORKER2);
        let guard = NoInodes;
        let probes = [
            "/nix/.rw-store/probe",
            "/nix/var/nix/temproots/probe",
            "/var/cache/nix-grpc-daemon/nix/probe",
        ];
        for probe in probes {
            let out = fail(WORKER2, &["touch", probe]);
            assert!(out.contains("No space left on device"), "{out}");
        }
        guard
    }
}

impl Drop for NoInodes {
    fn drop(&mut self) {
        run(WORKER2, &["rm", "-rf", NO_INODES]);
    }
}

fn instantiate(attr: &str, tag: &str, extra: &[&str]) -> String {
    let dep = expr("DEP");
    let mut cmd = vec!["nix-instantiate", dep.as_str(), "-A", attr, "--argstr", "tag", tag];
    cmd.extend_from_slice(extra);
    succeed(CLIENT, &cmd).trim().to_string()
}

/// `nix build` through the balancer in a unit of its own.
fn spawn_nix_build(unit: &str, args: &[&str]) {
    let envoy = envoy();
    let mut cmd = vec!["systemd-run", "--unit", unit, "nix", "build", "--store", envoy.as_str()];
    cmd.extend(["--eval-store", "auto"]);
    cmd.extend_from_slice(args);
    succeed(CLIENT, &cmd);
}

fn build_calls(w: Node) -> i64 {
    worker_metrics(w)
        .iter()
        .filter(|l| l.starts_with("nix_grpc_rpcs_total{") && l.contains(r#"method="BuildDerivation""#))
        .filter_map(|l| l.split_whitespace().last()?.parse::<f64>().ok())
        .sum::<f64>() as i64
}

/// Builds `drv` while a slow build that only worker1 may run holds its one
/// slot, so the scheduler places `drv` on worker2, which `lack` leaves
/// without room. Worker2 has to give the drv back for its disk, and worker1
/// builds it once it is free. Returns the client's log.
fn built_by_worker1_once_worker2_gave_it_back<G>(tag: &str, drv: &str, lack: impl FnOnce() -> G) -> String {
    // After a panic both builds are still going. They end here, not during
    // a later test.
    struct Release(String);
    impl Drop for Release {
        fn drop(&mut self) {
            release_slow();
            wait_unit_done(&self.0);
        }
    }
    let (busy, unit) = (format!("busy-{tag}"), format!("build-{tag}"));
    let slow = format!(
        r#"derivation {{ name = "{busy}"; system = builtins.currentSystem; requiredSystemFeatures = [ "vip" ]; builder = "/bin/sh"; args = [ "-c" "/bin/sh -c ': | {{ exec 3<>/proc/self/fd/0; read x <&3; }}' slow-holding; echo {tag} > $out" ]; }}"#
    );
    spawn_nix_build(&busy, &["--impure", "--expr", &slow]);
    let _release = Release(format!("{busy} {unit}"));
    retry(&[(CLIENT, &busy)], "a slow build holds worker1", || building() == [WORKER1]);
    let lack = lack();
    let count = |kinds: &[&str]| -> i64 {
        WORKERS
            .into_iter()
            .map(|w| kinds.iter().map(|kind| events(w, kind)).sum::<i64>())
            .sum()
    };
    let given = || count(&["given_back_TRANSIENT_FAILURE"]);
    // Every way a worker ends an assignment it took up, bar a build.
    let answered = || count(&["done_FAILED", "done_GIVEN_BACK"]);
    let (given0, answered0, calls) = (given(), answered(), build_calls(WORKER2));
    spawn_nix_build(&unit, &[&format!("{drv}^*")]);
    retry(&[], "worker2 answered for the drv, or the build ended", || {
        answered() > answered0 || unit_state(CLIENT, &unit) != "active"
    });
    assert!(build_calls(WORKER2) > calls, "worker2 never got the drv");
    assert!(
        given() > given0,
        "worker2 did not give {drv} back for its disk\n{}",
        journal(CLIENT, &unit)
    );
    drop(lack);
    release_slow();
    wait_unit_done(&format!("{busy} {unit}"));
    assert_unit_success(&unit);
    let out = succeed(CLIENT, &["nix-store", "-q", "--outputs", drv]);
    assert_eq!(holders(out.trim()), [WORKER1]);
    // Worker2 builds again. A build that ends there also clears the
    // scheduler's count of its failures, which would rest it at the third.
    let after = build(&envoy(), &format!("{tag}-after"), &["--arg", "features", r#"["w2"]"#]);
    assert_eq!(holders(&after), [WORKER2]);
    journal(CLIENT, &unit)
}

/// The nix-daemon cannot create the build's log: its error names the full
/// disk, and the other worker builds the drv.
#[test]
fn a_drv_whose_log_its_worker_cannot_create_is_built_by_the_other() {
    farm_ready();
    let drv = instantiate("input", "nolog", &[]);
    built_by_worker1_once_worker2_gave_it_back("nolog", &drv, NoLogDir::new);
}

/// Worker2 cannot fetch the drv, and the client's upload would find no room
/// there either: the other worker gets the drv and the upload.
#[test]
fn a_drv_its_worker_has_no_disk_to_fetch_is_built_by_the_other() {
    farm_ready();
    let drv = instantiate("input", "nodisk", &[]);
    built_by_worker1_once_worker2_gave_it_back("nodisk", &drv, NoInodes::new);
}

/// An input in the cache that worker2 has no disk to fetch is not missing
/// on the farm: the drv moves to worker1 and nothing is built again.
#[test]
fn an_input_its_worker_has_no_disk_for_is_not_rebuilt() {
    farm_ready();
    // vip builds the input on worker1, the job may run anywhere.
    let vip = ["--arg", "features", r#"["vip"]"#, "--arg", "jobFeatures", "[]"];
    let input = instantiate("input", "nodiskin", &vip);
    let envoy = envoy();
    let installable = format!("{input}^*");
    succeed(
        CLIENT,
        &["nix", "build", "--no-link", "--store", &envoy, "--eval-store", "auto", &installable],
    );
    let drv = instantiate("job", "nodiskin", &vip);
    succeed(CLIENT, &["nix", "copy", "--to", &direct(WORKER2), &drv]);
    let log = built_by_worker1_once_worker2_gave_it_back("nodiskin", &drv, NoInodes::new);
    assert!(!log.contains("farm lacks"), "{log}");
}

/// A worker without room for an upload answers that it is unavailable, which
/// the client retries: behind the balancer the next try can reach a worker
/// that has room. A client that names the worker gives up when its
/// `restart-grace` is spent.
#[test]
fn an_upload_its_worker_has_no_disk_for_is_retried() {
    farm_ready();
    let drv = instantiate("input", "nodiskup", &[]);
    let store = format!("{}&restart-grace=1", direct(WORKER2));
    let _lack = NoInodes::new();
    let o = run(CLIENT, &["nix", "copy", "--to", &store, &drv]);
    let out = o.combined();
    assert!(
        o.code != 0 && out.contains("out of space: ") && out.contains(", retrying"),
        "{out}"
    );
}

/// A full worker answers an upload that needs a path only the cache has as
/// unavailable, which the client retries, not as an error. A fetch of that
/// path it serves from the cache, which needs no disk, also when it has
/// looked nothing up since it started.
#[test]
fn an_upload_a_full_worker_has_no_disk_for_is_retried_and_a_fetch_is_served() {
    succeed(WORKER2, &["systemctl", "restart", UNIT]);
    farm_ready();
    let src = random_source("noroomref");
    succeed(CLIENT, &["nix", "copy", "--to", &direct(WORKER1), &src]);
    let drv = instantiate("job", "noroomref", &["--argstr", "inputPath", &src]);
    let store = format!("{}&restart-grace=1", direct(WORKER2));
    let _full = NoInodes::new();
    let upload = run(CLIENT, &["nix", "copy", "--to", &store, &drv]);
    let fetch = run(
        CLIENT,
        &["sh", "-c", r#"nix store dump-path --store "$1" "$2" > /dev/null"#, "sh", &store, &src],
    );
    assert!(upload.code != 0 && upload.combined().contains("retrying"), "{}", upload.combined());
    assert_eq!(fetch.code, 0, "{}", fetch.combined());
    fail(WORKER2, &["test", "-e", &src]);
}

/// The balancer sends a request to the worker in its `x-nix-worker` header,
/// for a system both workers build for and for one that nobody builds for.
/// Any other worker would refuse the build as "not scheduled here".
/// Counts requests, so nothing else may use the balancer meanwhile.
#[test]
fn x_nix_worker_picks_the_worker_on_every_system() {
    farm_ready();
    for cluster in ["riscv64-linux", "s390x-linux"] {
        wait_members(cluster, &WORKERS);
        let before = requests(cluster);
        // Any method will do: envoy counts the request at the host it picked.
        let script = format!(
            r#"for i in $(seq 20); do curl -s --http2 -o /dev/null --cacert {c}/public-ca.pem --cert {c}/ci.pem --key {c}/ci.key \
                 -H 'content-type: application/grpc' -H 'te: trailers' -H 'x-nix-system: {cluster}' -H 'x-nix-worker: {ip}:50051' \
                 --data-binary '' https://lb:50051/nix.remote.NixRemote/Probe || exit 1; done"#,
            c = certs(),
            ip = env("NGS_WORKER1_IP"),
        );
        succeed(LB, &["sh", "-c", &script]);
        let sent: Vec<(Node, i64)> = requests(cluster)
            .into_iter()
            .zip(before)
            .map(|((node, after), (_, before))| (node, after - before))
            .collect();
        assert_eq!(sent, vec![(WORKER1, 20), (WORKER2, 0)], "{cluster}");
    }
}

/// An input whose NAR the bucket lost is rebuilt and re-published, and both
/// of its users (one per worker) wait for that build. Both workers must be
/// free, or one user starts after the rebuild.
#[test]
fn an_input_whose_nar_the_cache_lost_is_built_again() {
    users_of_a_lost_input("lostnar", false);
}

/// As above, but the input has other bytes on every build, so niks3 puts up
/// a narinfo for the rebuild's NAR. worker2's nix-daemon, which kept the old
/// narinfo when it missed the input, looks the input up again.
#[test]
fn an_input_whose_nar_the_cache_lost_is_built_again_with_other_bytes() {
    users_of_a_lost_input("lostnondet", true);
}

fn users_of_a_lost_input(tag: &str, nondet: bool) {
    farm_ready();
    let dep = expr("DEP");
    let nondet = if nondet { "true" } else { "false" };
    // vip pins it to worker1; copying it there publishes it to niks3.
    let input = succeed(
        CLIENT,
        &[
            "nix-build",
            "--no-out-link",
            "--option",
            "extra-system-features",
            "vip",
            &dep,
            "-A",
            "input",
            "--argstr",
            "tag",
            tag,
            "--arg",
            "features",
            r#"["vip"]"#,
            "--arg",
            "nondet",
            nondet,
        ],
    )
    .trim()
    .to_string();
    succeed(
        CLIENT,
        &[
            "nix",
            "copy",
            "--no-check-sigs",
            "--to",
            &direct(WORKER1),
            &input,
        ],
    );
    succeed(CLIENT, &["nix-store", "--delete", &input]);
    succeed(WORKER1, &["nix-store", "--delete", &input]);
    lose_nar(&input);
    let missed = |w| events(w, "input_not_substitutable");
    let (missed1, missed2) = (missed(WORKER1), missed(WORKER2));
    let lost = |w| events(w, "input_lost");
    let (lost1, lost2) = (lost(WORKER1), lost(WORKER2));
    let users = format!(
        r#"map (f: (import {dep} {{ tag = "{tag}"; salt = f; features = [ "vip" ]; jobFeatures = [ f ]; nondet = {nondet}; }}).job) [ "vip" "w2" ]"#
    );
    let o = run(
        CLIENT,
        &[
            "nix",
            "build",
            "-L",
            "--no-link",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "--impure",
            "--expr",
            &users,
        ],
    );
    assert_eq!(o.code, 0, "{}", o.combined());
    // A user fetches a missing input once more; that fetch may find the
    // rebuild published, and miss nothing. The rebuild follows a miss.
    assert!(
        missed(WORKER1) > missed1 || missed(WORKER2) > missed2,
        "no user missed {input}"
    );
    // Not each miss: the other worker may probe after the input is back.
    assert!(
        lost(WORKER1) > lost1 || lost(WORKER2) > lost2,
        "no miss of {input} was counted as lost"
    );
}

fn farm_gives(path: &str) {
    let got = run(CLIENT, &["nix", "path-info", "--store", &envoy(), path]);
    assert_eq!(
        got.code,
        0,
        "the farm cannot give {path}: {}",
        got.combined()
    );
}

/// An input the farm counts as held whose NAR the cache lost: the dependant
/// below `tag`'s job cannot get it anywhere. Returns its path and NAR.
fn lost_input(tag: &str, nondet: bool, held: bool) -> (String, String) {
    let inp = input_only_in_the_cache(tag, nondet, held);
    let nar = nar_of(&inp);
    lose(&nar);
    // The farm still counts it as held: niks3 lists it as a closure root.
    succeed(
        CLIENT,
        &["nix-store", "--store", &envoy(), "--check-validity", &inp],
    );
    (inp, nar)
}

#[test]
fn lost_input_is_built_for_its_user_on_the_same_worker() {
    farm_ready();
    let (inp, nar) = lost_input("lostsame", false, false);
    // Nothing drains here, so a give-back of worker1's own is a placement
    // that expired unclaimed (Builder::tick).
    let no_shows = || events(WORKER1, "give_back");
    let no_shows0 = no_shows();
    let built = build_dep_job(&envoy(), "lostsame", r#"["vip"]"#, false);
    assert_eq!(built.code, 0, "the build failed: {}", built.stderr);
    assert!(
        built.stderr.contains(&format!("farm lacks '{inp}'")),
        "{inp} was not built anew: {}",
        built.stderr
    );
    assert_eq!(holders(&inp), [WORKER1]);
    // Published with niks3 checking the bucket, which took the NAR again.
    assert_eq!(cache_status(&nar), "200");
    // Worker1, the only vip builder, has one slot. Its user, given back and
    // placed again while it waited, was cancelled: the input's build did not
    // wait for that placement to expire.
    assert_eq!(no_shows() - no_shows0, 0, "a placement expired unused");
    farm_gives(built.stdout.trim());
}

#[test]
fn lost_input_rebuilt_on_one_worker_reaches_its_user_on_another() {
    farm_ready();
    let (inp, nar) = lost_input("lostcross", false, false);
    // The input builds on worker1 alone (vip), its user on worker2 alone (w2).
    let built = build_dep_job(&envoy(), "lostcross", r#"["w2"]"#, false);
    assert_eq!(built.code, 0, "the build failed: {}", built.stderr);
    assert!(
        built.stderr.contains(&format!("farm lacks '{inp}'")),
        "{inp} was not built anew: {}",
        built.stderr
    );
    assert_eq!(cache_status(&nar), "200");
    // Built on worker1, fetched from the cache by worker2.
    assert_eq!(holders(&inp), WORKERS);
    farm_gives(built.stdout.trim());
}

#[test]
fn lost_input_rebuilt_with_other_bytes_reaches_its_user_on_another() {
    farm_ready();
    // As the test above, but the input has other bytes on every build, so
    // its rebuild's NAR is another object than the one the cache lost.
    let (inp, nar) = lost_input("lostbytes", true, false);
    let built = build_dep_job(&envoy(), "lostbytes", r#"["w2"]"#, true);
    assert_eq!(built.code, 0, "the build failed: {}", built.stderr);
    assert!(
        built.stderr.contains(&format!("farm lacks '{inp}'")),
        "{inp} was not built anew: {}",
        built.stderr
    );
    // The cache's narinfo names the rebuild's NAR now, which it has.
    let rebuilt = nar_of(&inp);
    assert_ne!(rebuilt, nar, "the rebuild has the same bytes");
    assert_eq!(cache_status(&rebuilt), "200");
    assert_eq!(holders(&inp), WORKERS);
    farm_gives(built.stdout.trim());
}

/// From the last of a run's builds to its client's exit, which has only
/// its outputs to fetch then (about 0.6 s, from its last BuildDerivation to
/// its disconnect), counted in the polls of `retry` (harness.rs POLL,
/// 100 ms apart): 120 s at the least. Counted, not timed: a pause of the
/// whole sandbox (a farm freezing it) pauses the client too, and spends at
/// most one poll of it, the sleep that spans it ending at the thaw.
const LAST_BUILD_TO_EXIT_POLLS: u32 = 1200;

/// From the input's rebuild running to both its users having missed it
/// (the second miss came about 1.5 s after the rebuild was placed), counted
/// in the same polls: 120 s at the least.
const BOTH_MISSED_POLLS: u32 = 1200;

#[test]
fn lost_input_missed_by_two_users_at_once_is_built_once() {
    farm_ready();
    // Held: its rebuild runs until both users missed it. A user that comes
    // to the input once its rebuild is in the cache gets it on the retry
    // without cached narinfos (gatherInputs), and misses nothing.
    let (inp, nar) = lost_input("losttwo", false, true);
    let lost = |w| events(w, "input_lost");
    let (lost1, lost2) = (lost(WORKER1), lost(WORKER2));
    let builds = || events(WORKER1, "built") + events(WORKER2, "built");
    let builds0 = builds();
    // One user per worker, so both try the input at once.
    let users = format!(
        r#"map (u: (import {} {{ tag = "losttwo"; salt = u.salt; features = [ "vip" ]; jobFeatures = u.features; held = true; }}).job) [ {{ salt = "1"; features = [ "vip" ]; }} {{ salt = "2"; features = [ "w2" ]; }} ]"#,
        expr("DEP")
    );
    let built = std::thread::scope(|s| {
        let built = s.spawn(|| {
            run(
                CLIENT,
                &[
                    "nix",
                    "build",
                    "-L",
                    "--no-link",
                    "--print-out-paths",
                    "--store",
                    &envoy(),
                    "--eval-store",
                    "auto",
                    "--impure",
                    "--expr",
                    &users,
                ],
            )
        });
        // The rebuild, on worker1 alone (vip), is released once it runs and
        // both users missed the input. A user that never names it leaves the
        // rebuild held, and the client with it: once the rebuild has run for
        // `BOTH_MISSED_POLLS`, it is released, the client stopped, and the
        // test failed. Polls count only while the rebuild runs: a rebuild
        // that never starts still waits here.
        let mut fault = None;
        let mut polls = 0;
        retry(&[], "both users missed the input, its rebuild running", || {
            if built.is_finished() {
                return true;
            }
            if fault.is_none() {
                let running = run(WORKER1, BUILDER).code == 0;
                if running && lost(WORKER1) > lost1 && lost(WORKER2) > lost2 {
                    return true;
                }
                polls += u32::from(running);
                if polls > BOTH_MISSED_POLLS {
                    fault = Some(format!(
                        "not both users missed the input {BOTH_MISSED_POLLS} polls into its rebuild"
                    ));
                }
            }
            if fault.is_some() {
                release_slow();
                run(CLIENT, &["pkill", "-f", "nix buil[d] -L --no-link"]);
            }
            false
        });
        // Released until the users' build is over. Once the input and its
        // two users are built, a client waiting on a job nobody answers, or
        // on a further build, gives no event: it fails the test once it
        // outlives them by `LAST_BUILD_TO_EXIT_POLLS`, and is stopped, so
        // the test ends instead of holding its VM. A run that hangs before
        // its third build still waits here.
        let mut polls = 0;
        retry(&[], "the users' build over, its held builds released", || {
            if built.is_finished() {
                return true;
            }
            if fault.is_none() {
                release_slow();
                if builds() - builds0 >= 3 {
                    polls += 1;
                }
                if polls > LAST_BUILD_TO_EXIT_POLLS && !built.is_finished() {
                    fault = Some(format!(
                        "the client still running {LAST_BUILD_TO_EXIT_POLLS} polls after its last build"
                    ));
                }
            }
            if fault.is_some() {
                run(CLIENT, &["pkill", "-f", "nix buil[d] -L --no-link"]);
            }
            false
        });
        // A client stopped here panics its thread (its command killed),
        // with its output: the fault is the test's failure.
        let built = built.join();
        if let Some(fault) = fault {
            panic!("{fault}");
        }
        built.expect("the users' build")
    });
    assert_eq!(built.code, 0, "the build failed: {}", built.stderr);
    assert!(
        lost(WORKER1) > lost1 && lost(WORKER2) > lost2,
        "not both users missed {inp}"
    );
    // Each user that missed it says so, but the run builds it once: the
    // input and the two users are the only builds.
    assert!(
        built.stderr.contains(&format!("farm lacks '{inp}'")),
        "{inp} was not built anew: {}",
        built.stderr
    );
    let anew = builds() - builds0;
    assert_eq!(anew, 3, "{anew} builds for the input and its two users: {}", built.stderr);
    assert_eq!(cache_status(&nar), "200");
    let outs: Vec<&str> = built.stdout.split_whitespace().collect();
    assert_eq!(outs.len(), 2, "{}", built.stdout);
    for out in outs {
        farm_gives(out);
    }
}

#[test]
fn an_input_a_substituter_offers_unsigned_is_built() {
    farm_ready();
    let dep = expr("DEP");
    let offer = env("NGS_OFFER_URL");
    let tag = "offered2";
    // The input, built on the client only, then offered unsigned and deleted there.
    let inp = succeed(
        CLIENT,
        &[
            "nix-build",
            "--no-out-link",
            &dep,
            "-A",
            "input",
            "--argstr",
            "tag",
            tag,
        ],
    );
    let inp = inp.trim();
    succeed(CLIENT, &["nix", "copy", "--to", &offer, inp]);
    succeed(CLIENT, &["nix-store", "--delete", inp]);
    for w in WORKERS {
        fail(w, &["test", "-e", inp]);
        let dry = succeed(
            w,
            &[
                "sh",
                "-c",
                r#"NIX_REMOTE=daemon nix-store --realise --dry-run "$1" 2>&1"#,
                "sh",
                inp,
            ],
        );
        assert!(
            dry.contains("will be fetched"),
            "{} is not offered {inp}: {dry}",
            w.0
        );
    }
    // No builder can fetch the input, so the build must make it first.
    let built = run(
        CLIENT,
        &[
            "nix",
            "build",
            "-L",
            "--no-link",
            "--print-out-paths",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "-f",
            &dep,
            "job",
            "--argstr",
            "tag",
            tag,
        ],
    );
    assert_eq!(
        built.code, 0,
        "the build on an input offered unsigned failed: {}",
        built.stderr
    );
    for path in [inp, built.stdout.trim()] {
        let got = run(
            CLIENT,
            &["nix", "path-info", "--store", &envoy(), path],
        );
        assert_eq!(
            got.code,
            0,
            "the farm cannot give {path}: {}",
            got.combined()
        );
    }
}

/// A worker whose store is full still names an input the cache lost: no
/// worker could get it, so giving the build back unnamed would only send it
/// round the farm.
#[test]
fn a_full_worker_names_an_input_the_cache_lost() {
    farm_ready();
    let tag = "lostfull";
    let inp = input_only_in_the_cache(tag, false, false);
    lose(&format!("{}.narinfo", &inp["/nix/store/".len()..][..32]));
    let lost = || events(WORKER2, "input_lost");
    let lost0 = lost();
    let unit = format!("build-{tag}");
    // Worker2 holds the job's drv, or with its disk full it gives the build
    // back before it looks at any input.
    let drv = instantiate("job", tag, &["--arg", "features", r#"["vip"]"#, "--arg", "jobFeatures", r#"["w2"]"#]);
    succeed(CLIENT, &["nix", "copy", "--to", &direct(WORKER2), &drv]);
    let full = NoInodes::new();
    spawn_nix_build(&unit, &["-L", "--no-link", &format!("{drv}^*")]);
    // Until worker2 names it, the build ends, or three minutes: the assertion
    // below, not this wait, says which.
    let deadline = Instant::now() + std::time::Duration::from_secs(180);
    while lost() == lost0 && unit_state(CLIENT, &unit) == "active" && Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
    let named = lost() > lost0;
    drop(full);
    // The union's wait_unit_done has no deadline (N5); `timeout 240` keeps
    // the recut's bound on the wait for the unit to end.
    succeed(
        CLIENT,
        &["timeout", "240", "sh", "-c", r#"while systemctl is-active -q "$1"; do sleep 1; done"#, "sh", &unit],
    );
    assert!(named, "the full worker2 gave {inp} back unnamed\n{}", journal(CLIENT, &unit));
}

/// Until this is dropped, niks3 does not answer worker2 what it holds, so
/// worker2 cannot tell what the cache lost. Narinfos and NARs still come:
/// nix disables a substituter that fails for 60 s, which would fail the
/// tests after this one.
struct NoCache;

impl NoCache {
    fn new() -> Self {
        for tables in ["iptables", "ip6tables"] {
            succeed(WORKER2, &Self::rule(tables, "-I"));
        }
        NoCache
    }

    fn rule<'a>(tables: &'a str, op: &'a str) -> Vec<&'a str> {
        vec![
            tables, op, "OUTPUT", "-p", "tcp", "--dport", "5751", "-m", "string", "--algo", "bm", "--string",
            "/api/objects/exists", "-j", "REJECT", "--reject-with", "tcp-reset",
        ]
    }
}

impl Drop for NoCache {
    fn drop(&mut self) {
        for tables in ["iptables", "ip6tables"] {
            run(WORKER2, &Self::rule(tables, "-D"));
        }
    }
}

/// A full worker that cannot ask the cache names no input: it answers out
/// of space, as when the cache cannot tell. A hold needs new inodes, so the
/// disk fills only once the client's plan has queried (and held) with room:
/// a slow build takes worker2's one slot, and the job waits in the queue.
/// Then worker2 gets a second slot (its nix.conf includes the file written
/// here), and the slow build keeps running: ending it would free inodes.
#[test]
fn a_full_worker_that_cannot_ask_the_cache_names_no_input() {
    farm_ready();
    let tag = "lostnocache";
    let inp = input_only_in_the_cache(tag, false, false);
    lose(&format!("{}.narinfo", &inp["/nix/store/".len()..][..32]));
    let lost = || events(WORKER2, "input_lost");
    let lost0 = lost();
    let unit = format!("build-{tag}");
    let drv = instantiate("job", tag, &["--arg", "features", r#"["vip"]"#, "--arg", "jobFeatures", r#"["w2"]"#]);
    succeed(CLIENT, &["nix", "copy", "--to", &direct(WORKER2), &drv]);
    let slot = format!("{tag}-slot");
    let slow = expr("SLOW");
    let envoy = envoy();
    let cmd = [
        "systemd-run", "--unit", slot.as_str(), "nix", "build", "--store", envoy.as_str(), "--eval-store", "auto", "-f",
        slow.as_str(), "--argstr", "tag", slot.as_str(), "--arg", "features", r#"["w2"]"#,
    ];
    // Ends the slow build and takes worker2's second slot away, also when
    // the test fails.
    struct Slot(String);
    impl Drop for Slot {
        fn drop(&mut self) {
            run(WORKER2, &["rm", "-f", "/run/nix-max-jobs.conf"]);
            run(WORKER2, &["systemctl", "kill", "--kill-whom=main", "--signal=SIGHUP", UNIT]);
            run(CLIENT, &["systemctl", "stop", &self.0]);
            release_slow();
        }
    }
    succeed(CLIENT, &cmd);
    let _slot = Slot(slot.clone());
    retry(&[(CLIENT, slot.as_str())], "worker2 runs the slow build", || building().contains(&WORKER2));
    spawn_nix_build(&unit, &["-L", "--no-link", &format!("{drv}^*")]);
    retry(&[(CLIENT, unit.as_str())], "the job waits for worker2", || {
        gauge_sum(leader(), r#"kind="queued""#) >= 1
    });
    let full = NoInodes::new();
    let nocache = NoCache::new();
    let builds = || journal_count(WORKER2, UNIT, "event=rpc_start method=BuildDerivation");
    let builds0 = builds();
    let slots = gauge(WORKER2, "nix_grpc_build_slots");
    write_file(WORKER2, "/run/nix-max-jobs.conf", &format!("max-jobs = {}", slots + 1));
    let reloads = journal_count(WORKER2, UNIT, "event=max_jobs from=");
    succeed(WORKER2, &["systemctl", "kill", "--kill-whom=main", "--signal=SIGHUP", UNIT]);
    wait_journal_above(WORKER2, UNIT, "event=max_jobs from=", reloads, &[UNIT]);
    // Until the client hears worker2 is out of space or worker2 names the
    // input, whichever comes first; the build ending first fails the test.
    let answered = || journal(CLIENT, &unit).contains("out of space") || lost() > lost0;
    retry(&[(CLIENT, unit.as_str())], "worker2 out of space, or the input named", answered);
    let named = lost() > lost0;
    let reached = builds() > builds0;
    let out = journal(CLIENT, &unit);
    run(CLIENT, &["systemctl", "stop", &unit]);
    drop(nocache);
    drop(full);
    assert!(reached, "worker2 never got the build on its full disk, so this proves nothing\n{out}");
    assert!(!named, "worker2 named {inp} without a cache to ask\n{out}");
    assert!(out.contains("out of space"), "{out}");
}

/// An input whose narinfo the bucket lost, while niks3 still holds it, is
/// named and built anew.
#[test]
fn an_input_whose_narinfo_the_cache_lost_is_built_again() {
    farm_ready();
    let tag = "lostinfo";
    let inp = input_only_in_the_cache(tag, false, false);
    lose(&format!("{}.narinfo", &inp["/nix/store/".len()..][..32]));
    let lost = || events(WORKER1, "input_lost");
    let lost0 = lost();
    let built = build_dep_job(&envoy(), tag, r#"["vip"]"#, false);
    assert_eq!(built.code, 0, "the build failed: {}", built.stderr);
    assert!(
        built.stderr.contains(&format!("farm lacks '{inp}'")),
        "{inp} was not built anew: {}",
        built.stderr
    );
    assert!(lost() > lost0, "the miss of {inp} was not counted as lost");
}

/// An input that niks3 no longer lists, which another substituter offers but
/// worker1 cannot get from it, is given back, not named and built anew: the
/// cache did not lose it. niks3's GC takes it after the client counted the
/// farm holding it, while the job waits for worker1's one slot. Named to run
/// before an_input_fetch_that_fails_is_given_back_not_rebuilt: if that one
/// fails early, worker1's connections still shun the cache for 60 s.
#[test]
fn a_root_niks3_dropped_after_planning_is_given_back_not_rebuilt() {
    farm_ready();
    let tag = "dropped";
    let inp = input_only_in_the_cache(tag, false, false);
    let narinfo = format!("{}.narinfo", &inp["/nix/store/".len()..][..32]);
    let nar = nar_of(&inp);
    // Offered by the other substituter too, signed with the cache's key,
    // which the builders trust.
    let offer = env("NGS_OFFER_URL");
    succeed(
        CLIENT,
        &[
            "nix",
            "copy",
            "--no-check-sigs",
            "--from",
            &env("NGS_NIKS3_URL"),
            "--to",
            &offer,
            &inp,
        ],
    );
    let slow = "dropped-slow";
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            slow,
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "-f",
            &expr("SLOW"),
            "--argstr",
            "tag",
            slow,
            "--arg",
            "features",
            r#"["vip"]"#,
        ],
    );
    retry(&[(CLIENT, slow)], "worker1 runs the slow build", || {
        building().contains(&WORKER1)
    });
    let job = "dropped-job";
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            job,
            "nix",
            "build",
            "-L",
            "--no-link",
            "--store",
            &format!("{}&reschedule-retries=2", envoy()),
            "--eval-store",
            "auto",
            "-f",
            &expr("DEP"),
            "job",
            "--argstr",
            "tag",
            tag,
            "--arg",
            "features",
            r#"["vip"]"#,
        ],
    );
    retry(&[(CLIENT, job)], "the job waits for worker1", || {
        gauge_sum(leader(), r#"kind="queued""#) >= 1
    });
    // niks3's GC takes it: niks3 no longer lists it, nothing in the bucket.
    succeed(
        LB,
        &[
            "runuser",
            "-u",
            "postgres",
            "--",
            "psql",
            "-d",
            "niks3",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            &format!(
                "UPDATE objects SET deleted_at = timezone('UTC', now()), \
                 first_deleted_at = timezone('UTC', now()) WHERE key = '{narinfo}'"
            ),
        ],
    );
    lose(&narinfo);
    lose(&nar);
    // And no builder gets its NAR from the other substituter.
    succeed(
        CLIENT,
        &[
            "sh",
            "-c",
            r#"rm "$1/$(sed -n 's/^URL: //p' "$1/$2")""#,
            "sh",
            offer.trim_start_matches("file://"),
            &narinfo,
        ],
    );
    let count = |kind| events(WORKER1, kind);
    let (lost0, missed0) = (count("input_lost"), count("input_not_substitutable"));
    assert!(building().contains(&WORKER1), "the slow build ended before the input was gone");
    release_slow();
    wait_unit_done(&format!("{slow} {job}"));
    let out = query(CLIENT, &["journalctl", "-u", job, "-o", "cat", "--no-pager"]);
    assert_ne!(unit_result(CLIENT, job), "success", "{out}");
    assert!(out.contains("gave up after 3 reschedules"), "{out}");
    assert!(
        out.contains("there is no substituter that can build it"),
        "not the input that failed: {out}"
    );
    assert!(!out.contains("farm lacks"), "built anew: {out}");
    assert_eq!(count("input_lost"), lost0);
    assert!(count("input_not_substitutable") - missed0 >= 3);
}

/// Until this is dropped, the cache (port 5751) resets worker1's downloads
/// of one NAR as root, which its nix-daemon runs as. Everything else still
/// comes, and nix-grpc-daemon, another user, still reaches that NAR.
struct NarRefused(String);

impl NarRefused {
    fn new(nar: &str) -> Self {
        let refused = Self(format!("GET /{nar}"));
        for tables in ["iptables", "ip6tables"] {
            succeed(WORKER1, &refused.rule(tables, "-I"));
        }
        refused
    }

    fn rule<'a>(&'a self, tables: &'a str, op: &'a str) -> Vec<&'a str> {
        vec![
            tables,
            op,
            "OUTPUT",
            "-p",
            "tcp",
            "--dport",
            "5751",
            "-m",
            "owner",
            "--uid-owner",
            "0",
            "-m",
            "string",
            "--algo",
            "bm",
            "--string",
            self.0.as_str(),
            "-j",
            "REJECT",
            "--reject-with",
            "tcp-reset",
        ]
    }
}

impl Drop for NarRefused {
    fn drop(&mut self) {
        for tables in ["iptables", "ip6tables"] {
            run(WORKER1, &self.rule(tables, "-D"));
        }
    }
}

/// A NAR download that fails is not a NAR the cache lost: the input is not
/// named, and the client asks the scheduler again instead of building it.
#[test]
fn an_input_fetch_that_fails_is_given_back_not_rebuilt() {
    farm_ready();
    let tag = "fetchfail";
    let inp = input_only_in_the_cache(tag, false, false);
    let store = format!("{}&reschedule-retries=2", envoy());
    let count = |kind| events(WORKER1, kind);
    let (lost0, missed0) = (count("input_lost"), count("input_not_substitutable"));
    let failed = {
        let _refused = NarRefused::new(&nar_of(&inp));
        build_dep_job(&store, tag, r#"["vip"]"#, false)
    };
    assert!(
        failed.code != 0 && failed.stderr.contains("gave up after 3 reschedules"),
        "{}",
        failed.combined()
    );
    // What nix says for a NAR the cache lost too.
    assert!(
        failed
            .stderr
            .contains("there is no substituter that can build it"),
        "not the NAR download that failed: {}",
        failed.stderr
    );
    assert!(
        !failed.stderr.contains("farm lacks"),
        "built anew on a fetch that failed: {}",
        failed.stderr
    );
    assert_eq!(count("input_lost"), lost0);
    // One per placement: 3 the client counts, and maybe one it does not, for
    // a message it reads as the worker going away: goneAway (retry.hh)
    // matches the "Connection reset" in nix's error.
    let missed = count("input_not_substitutable") - missed0;
    assert!((3..=4).contains(&missed), "{missed} placements missed the input");
    assert!(holders(&inp).is_empty(), "{:?}", holders(&inp));
    // Without the reset worker1 gets the input, no build of it needed: on a
    // connection of its own while the ones that failed still shun the cache.
    let mut last = String::new();
    retry(&[], "the build gets the input again", || {
        let o = build_dep_job(&store, tag, r#"["vip"]"#, false);
        last += &o.stderr;
        o.code == 0
    });
    assert!(!last.contains("farm lacks"), "{last}");
    assert_eq!(holders(&inp), [WORKER1]);
    // nix shuns a cache for 60 s on a connection a download from it failed
    // on, and worker1's daemon keeps those connections: a fresh daemon opens
    // fresh ones, as the next tests expect.
    succeed(WORKER1, &["systemctl", "restart", "nix-grpc-daemon.service"]);
}

#[test]
fn an_upload_slower_than_the_expect_timeout_keeps_the_assignment() {
    farm_ready();
    let big = succeed(
        CLIENT,
        &[
            "sh",
            "-c",
            "head -c 24M /dev/urandom > /tmp/slow && nix-store --add /tmp/slow",
        ],
    )
    .trim()
    .to_string();
    // ~96 s for the upload, longer than a builder keeps an Expect nobody claimed (60 s).
    succeed(
        CLIENT,
        &[
            "tc", "qdisc", "add", "dev", "eth1", "root", "tbf", "rate", "2mbit", "burst", "32kbit",
            "latency", "400ms",
        ],
    );
    let o = run(
        CLIENT,
        &[
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "-f",
            &expr("DEP"),
            "job",
            "--argstr",
            "tag",
            "slow-upload",
            "--argstr",
            "inputPath",
            &big,
        ],
    );
    succeed(CLIENT, &["tc", "qdisc", "del", "dev", "eth1", "root"]);
    let out = o.combined();
    assert_eq!(o.code, 0, "{out}");
    // Before, the Expect ran out mid-upload: "not scheduled here", and the
    // next worker got the same upload.
    assert!(!out.contains("asking the scheduler again"), "{out}");
}

#[test]
fn a_builder_stopped_mid_upload_lets_it_land_and_the_build_moves_on() {
    farm_ready();
    let big = succeed(
        CLIENT,
        &[
            "sh",
            "-c",
            "head -c 16M /dev/urandom > /tmp/big && nix-store --add /tmp/big",
        ],
    )
    .trim()
    .to_string();
    // ~16 s for the upload, so the stop lands while it is in flight.
    struct Unthrottle;
    impl Drop for Unthrottle {
        fn drop(&mut self) {
            run(CLIENT, &["tc", "qdisc", "del", "dev", "eth1", "root"]);
        }
    }
    succeed(
        CLIENT,
        &[
            "tc", "qdisc", "add", "dev", "eth1", "root", "tbf", "rate", "8mbit", "burst", "32kbit",
            "latency", "400ms",
        ],
    );
    let unthrottle = Unthrottle;
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "up",
            "nix",
            "build",
            "--store",
            // A worker leaving is not the job's fault, so no retry is spent on it.
            &format!("{}&reschedule-retries=0", envoy()),
            "--eval-store",
            "auto",
            "-f",
            &expr("DEP"),
            "job",
            "--argstr",
            "tag",
            "drain-upload",
            "--argstr",
            "inputPath",
            &big,
        ],
    );
    let uploading = |w: Node| gauge(w, r#"nix_grpc_inflight{kind="AddMultipleToStore"}"#) > 0;
    let mut busy = None;
    retry(&[(CLIENT, "up")], "an upload is in flight", || {
        busy = WORKERS.into_iter().find(|&w| uploading(w));
        busy.is_some()
    });
    let busy = busy.unwrap();
    let landed = || journal_count(busy, UNIT, "event=rpc method=AddMultipleToStore");
    let landed0 = landed();
    // Like a CI job leaving: one SIGTERM, nothing building there.
    succeed(
        busy,
        &["systemctl", "stop", "--no-block", "nix-grpc-daemon.service"],
    );
    wait_unit_done("up");
    drop(unthrottle);
    assert_unit_success("up");
    assert_no_journal(CLIENT, "up", "Cancelling all calls");
    // The stopping builder took the upload in and answered it (published to
    // niks3 too), rather than the client sending it again elsewhere.
    assert!(
        landed() > landed0,
        "the stopping builder did not answer the upload in flight: {}",
        journal(busy, UNIT)
    );
    succeed(busy, &["systemctl", "start", "nix-grpc-daemon.service"]);
    wait_members(&system(), &WORKERS);
}

/// worker1 has no `maxJobs`, and its nix.conf includes the file written here
/// (farm.nix). On SIGHUP it reads nix's max-jobs again, the scheduler counts
/// its new slots, and the daemon is the same process throughout.
#[test]
fn sighup_rereads_nix_max_jobs_and_the_scheduler_counts_it() {
    farm_ready();
    let conf = "/run/nix-max-jobs.conf";
    let pid = || query(WORKER1, &["systemctl", "show", "-P", "MainPID", UNIT]);
    let own = || gauge(WORKER1, "nix_grpc_build_slots");
    let total = || gauge_sum(leader(), r#"kind="slots""#);
    let hup = |logs: &str| {
        let before = journal_count(WORKER1, UNIT, logs);
        succeed(
            WORKER1,
            &["systemctl", "kill", "--kill-whom=main", "--signal=SIGHUP", UNIT],
        );
        wait_journal_above(WORKER1, UNIT, logs, before, &[UNIT]);
    };
    let lines = || {
        (
            journal_count(WORKER1, UNIT, "event=max_jobs from="),
            journal_count(WORKER1, UNIT, "event=max_jobs_unreadable"),
        )
    };
    // Taken away again if the test fails: nix on worker1 reads the file too.
    struct RemoveConf;
    impl Drop for RemoveConf {
        fn drop(&mut self) {
            run(WORKER1, &["rm", "-f", "/run/nix-max-jobs.conf"]);
        }
    }
    let _remove = RemoveConf;
    let (pid0, own0, total0, lines0) = (pid(), own(), total(), lines());
    write_file(WORKER1, conf, &format!("max-jobs = {}", own0 + 3));
    hup("event=max_jobs from=");
    // As within(), saying what was counted if not.
    let counted = || own() == own0 + 3 && total() == total0 + 3;
    for _ in 0..STEP_SECS * 2 {
        if counted() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    if !counted() {
        let slots: Vec<String> = worker_metrics(leader())
            .into_iter()
            .filter(|l| l.starts_with("nix_grpc_sched_system") && l.contains(r#"kind="slots""#))
            .collect();
        panic!(
            "not within {STEP_SECS}s: the scheduler counts worker1's new slots: own {} (was {own0}), total {} (was {total0}); the leader's:\n{}",
            own(),
            total(),
            slots.join("\n")
        );
    }
    // A value nix refuses changes nothing worker1 offers. Its nix-daemon
    // reads the file too and refuses every connection: the local-daemon
    // probe marks worker1 unavailable, and the scheduler counts none of its
    // slots until the file is gone.
    let down = "event=unhealthy reason=local_daemon";
    let down0 = journal_count(WORKER1, UNIT, down);
    write_file(WORKER1, conf, "max-jobs = lots");
    hup("event=max_jobs_unreadable");
    within(STEP_SECS, "worker1's nix-daemon refused: event=unhealthy reason=local_daemon", || {
        journal_count(WORKER1, UNIT, down) > down0
    });
    within(STEP_SECS, "worker1 keeps its slots, the scheduler counts none of them", || {
        own() == own0 + 3 && total() == total0 - own0
    });
    succeed(WORKER1, &["rm", conf]);
    hup("event=max_jobs from=");
    within(STEP_SECS, "back to nix.conf's own max-jobs", || {
        own() == own0 && total() == total0
    });
    assert_eq!(pid(), pid0, "nix-grpc-daemon restarted");
    // One re-read for each signal and none without one: the serve loop looks
    // at the signal once a second.
    sleep(3);
    assert_eq!(lines(), (lines0.0 + 2, lines0.1 + 1));
}

#[test]
fn an_upload_cut_off_again_and_again_while_it_imports_is_retried() {
    farm_ready();
    let tag = "import-held";
    let top = succeed(
        CLIENT,
        &["nix-instantiate", &expr("JOB"), "--argstr", "tag", tag],
    )
    .trim()
    .to_string();
    // In CI the builders spent minutes completing the derivations'
    // references from a throttled cache, before they held the paths. A held
    // lock on one of them keeps the import from finishing here.
    let lock = format!("{top}.lock");
    struct Release;
    impl Drop for Release {
        fn drop(&mut self) {
            for w in WORKERS {
                run(w, &["systemctl", "stop", "hold-import"]);
            }
        }
    }
    let release = Release;
    for w in WORKERS {
        // Like nix-daemon, in a mount namespace of its own with the store writable.
        let hold = format!(
            "mount -o remount,rw,bind /nix/store 2>/dev/null; exec flock {lock} sleep infinity"
        );
        succeed(
            w,
            &[
                "systemd-run",
                "--unit",
                "hold-import",
                "--setenv=PATH=/run/current-system/sw/bin",
                "unshare",
                "-m",
                "sh",
                "-c",
                &hold,
            ],
        );
        let held = format!("flock -n -E 99 {lock} true; [ $? = 99 ]");
        retry(&[(w, "hold-import")], "the lock is held", || {
            run(w, &["sh", "-c", &held]).code == 0
        });
    }
    let pattern = "event=rpc_start method=AddMultipleToStore";
    let started = || WORKERS.map(|w| journal_count(w, UNIT, pattern));
    let mut seen = started();
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "held-import",
            "nix",
            "build",
            "--store",
            &format!("{}&restart-grace=10", envoy()),
            "--eval-store",
            "auto",
            "-f",
            &expr("JOB"),
            "--argstr",
            "tag",
            tag,
        ],
    );
    let retries = || journal_count(CLIENT, "held-import", ", retrying");
    // In CI the builders holding it left one after the other, over longer
    // than the restart grace in all. Before, the client gave up then.
    for _ in 0..2 {
        let mut busy = None;
        retry(&[(CLIENT, "held-import")], "an upload started", || {
            let now = started();
            busy = (0..WORKERS.len()).find(|&i| now[i] > seen[i]).map(|i| WORKERS[i]);
            seen = now;
            busy.is_some()
        });
        sleep(12);
        let busy = busy.unwrap();
        // Like the builder's tunnel going away: "reset reason: connection termination".
        // Only the balancer's connection that carries the upload: the builder
        // logs the balancer's end of it as the peer of the call counted above.
        let calls = journal_matches(busy, UNIT, pattern);
        let peer = calls.last().unwrap().split_whitespace().find(|t| t.starts_with("peer="));
        let sport = format!(":{}", peer.unwrap().rsplit(':').next().unwrap());
        let ip = env(&format!("NGS_{}_IP", busy.0.to_uppercase()));
        let before = retries();
        succeed(LB, &["ss", "-tK", "dst", &ip, "dport", "=", ":50051", "sport", "=", &sport]);
        retry(&[(CLIENT, "held-import")], "the client retried", || retries() > before);
    }
    drop(release);
    wait_unit_done("held-import");
    assert_unit_success("held-import");
}

/// The same for a job nix's build hook (`--builders`) hands over: one
/// derivation at a time, so no plan names the producers of its inputs. At
/// the first miss the producer is found among the job's input derivations:
/// the one that outputs the input, which sorts between two that do not. The job reads the input and exits 7, and its derivation sorts
/// after the producer's, which tells the result the hook gets from the
/// producer's.
#[test]
fn a_lost_input_is_built_for_a_build_hook_s_job() {
    farm_ready();
    let file = "/root/losthook.nix";
    write_file(
        CLIENT,
        file,
        &format!(
            r#"{{ tag }}:
rec {{
  inherit (import {dep} {{ inherit tag; features = [ "vip" ]; }}) input;
  others = map (n: derivation {{
    name = "other-input-${{tag}}-${{n}}";
    system = builtins.currentSystem;
    builder = "/bin/sh";
    args = [ "-c" "echo ${{n}} > $out" ];
  }}) [ "a" "b" ];
  job = derivation {{
    name = "reads-input-${{tag}}";
    system = builtins.currentSystem;
    builder = "/bin/sh";
    args = [ "-c" "read x < ${{input}}; echo READ-$x; : ${{toString others}}; exit 7" ];
  }};
  fits = builtins.toJSON (
    input.drvPath < job.drvPath
    && builtins.any (other: other.drvPath < input.drvPath) others
    && builtins.any (other: input.drvPath < other.drvPath) others
  );
}}"#,
            dep = expr("DEP")
        ),
    );
    let eval = |tag: &str, attr: &str| {
        succeed(
            CLIENT,
            &[
                "nix", "eval", "--raw", "-f", file, "--argstr", "tag", tag, attr,
            ],
        )
        .trim()
        .to_string()
    };
    let tag = (0..32)
        .map(|i| format!("losthook{i}"))
        .find(|tag| eval(tag, "fits") == "true")
        .expect("no tag whose derivations sort in that order");
    let tag = tag.as_str();
    let producer = eval(tag, "input.drvPath");
    let producer = &producer["/nix/store/".len()..];
    let input = succeed(
        CLIENT,
        &[
            "nix-build",
            "--no-out-link",
            "--option",
            "extra-system-features",
            "vip",
            file,
            "-A",
            "input",
            "--argstr",
            "tag",
            tag,
        ],
    )
    .trim()
    .to_string();
    // Copying it to worker1 publishes it to niks3. The client keeps it, so
    // the hook uploads nothing: the farm counts the path as held.
    succeed(
        CLIENT,
        &[
            "nix",
            "copy",
            "--no-check-sigs",
            "--to",
            &direct(WORKER1),
            &input,
        ],
    );
    succeed(WORKER1, &["nix-store", "--delete", &input]);
    let nar = nar_of(&input);
    lose_nar(&input);
    let hook = hook();
    let mut cmd = vec![
        "sh",
        "-c",
        r#"NIX_REMOTE=daemon exec "$@""#,
        "sh",
        "nix",
        "build",
        "-L",
    ];
    cmd.extend(hook.iter().map(String::as_str));
    cmd.extend(["--no-link", "-f", file, "job", "--argstr", "tag", tag]);
    let built = run(CLIENT, &cmd);
    let out = built.combined();
    assert_ne!(built.code, 0, "{out}");
    assert!(
        !out.contains(&format!("worker lacks '{input}', uploading it again")),
        "an upload, not the producer, followed the first miss of {input}: {out}"
    );
    assert!(
        out.contains(&format!("farm lacks '{input}', building '{producer}' too")),
        "{input} was not built again: {out}"
    );
    assert!(
        out.contains(&format!("READ-{tag}")),
        "the job did not read {input}: {out}"
    );
    assert!(
        out.contains("exit code 7"),
        "the hook did not get the job's own result: {out}"
    );
    assert_eq!(cache_status(&nar), "200");
}

/// A planned job misses the output of a job of its own run, whose NAR the
/// bucket lost after it was built: no plan names a producer for that. The
/// first miss finds the producer among the input derivations, where it is
/// done already; each later miss places the job again, until the client's
/// reschedule-retries run out. `held` keeps the job back until the NAR is
/// gone, and the pins send every placement of the job to worker2, which
/// never had the input.
#[test]
fn an_input_that_stays_lost_fails_its_user_after_reschedule_retries() {
    farm_ready();
    let file = "/root/lostagain.nix";
    write_file(
        CLIENT,
        file,
        &format!(
            r#"rec {{
  inherit (import {dep} {{ tag = "lostagain"; features = [ "vip" ]; }}) input;
  held = derivation {{
    name = "holds-lostagain";
    system = builtins.currentSystem;
    requiredSystemFeatures = [ "vip" ];
    builder = "/bin/sh";
    args = [ "-c" "/bin/sh -c ': | {{ exec 3<>/proc/self/fd/0; read x <&3; }}' slow-holding; : ${{input}}; echo held > $out" ];
  }};
  job = derivation {{
    name = "reads-lostagain";
    system = builtins.currentSystem;
    requiredSystemFeatures = [ "w2" ];
    builder = "/bin/sh";
    args = [ "-c" "read x < ${{input}}; : ${{held}}; echo $x > $out" ];
  }};
}}"#,
            dep = expr("DEP")
        ),
    );
    let input = succeed(
        CLIENT,
        &["nix", "eval", "--raw", "-f", file, "input.outPath"],
    );
    let input = input.trim();
    let store = envoy();
    let cmd = [
        "nix",
        "build",
        "-L",
        "--no-link",
        "--store",
        &store,
        "--eval-store",
        "auto",
        "-f",
        file,
        "job",
    ];
    let built = std::thread::scope(|s| {
        let client = s.spawn(|| run(CLIENT, &cmd));
        // `held` starts once the input is published, the job after `held`.
        retry(&[], "a slow build is running", || {
            client.is_finished() || !building().is_empty()
        });
        lose_nar(input);
        release_slow();
        client.join().expect("the client did not end")
    });
    let out = built.combined();
    assert_ne!(built.code, 0, "{out}");
    assert!(
        !out.contains(&format!("worker lacks '{input}', uploading it again")),
        "an upload, not the producer, followed the first miss of {input}: {out}"
    );
    let lookup = format!("farm lacks '{input}', building '");
    assert_eq!(
        out.matches(&lookup).count(),
        1,
        "not one lookup for {input}: {out}"
    );
    assert!(
        out.contains(&format!("input '{input}' is still missing on the farm, asking the scheduler again")),
        "the second miss of {input} did not give the job back: {out}"
    );
    assert!(
        out.contains("gave up after 9 reschedules"),
        "the misses of {input} did not end in the client's reschedule-retries: {out}"
    );
    // The lookup found the input's job done: no worker built it a second time.
    let builds: usize = WORKERS
        .into_iter()
        .map(|w| journal_matches(w, UNIT, "method=BuildDerivation.*local-input-lostagain").len())
        .sum();
    assert_eq!(builds, 1, "{input} was not built exactly once: {out}");
}

/// A client that asks the scheduler to keep its builds (`grpc-linger`) is
/// killed while its build waits in the queue for a feature no builder has:
/// the build counts as `lingering`, and is forgotten once that time is over.
#[test]
fn a_queued_build_is_kept_for_the_linger_its_client_asked() {
    farm_ready();
    let series = |kind: &str| {
        gauge(
            leader(),
            &format!(
                r#"nix_grpc_sched_system{{features="linger",kind="{kind}",system="{}"}}"#,
                system()
            ),
        )
    };
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "linger",
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "--option",
            "grpc-linger",
            "20",
            "-f",
            &expr("JOB"),
            "--argstr",
            "tag",
            "linger",
            "--arg",
            "features",
            r#"["linger"]"#,
        ],
    );
    retry(&[(CLIENT, "linger")], "the build waits in the queue", || series("queued") > 0);
    succeed(CLIENT, &["systemctl", "kill", "-s", "KILL", "linger"]);
    retry(&[], "the queued build is kept", || series("lingering") > 0);
    retry(&[], "the kept build is forgotten", || {
        series("lingering") == 0
    });
}

/// Moves the scheduler to `w`.
fn lead(w: Node) {
    if leader() == w {
        return;
    }
    let was = leader();
    let pattern = "event=scheduler_take_over";
    let before = journal_count(w, UNIT, pattern);
    succeed(was, &["systemctl", "stop", "nix-grpc-daemon.service"]);
    wait_journal_above(w, UNIT, pattern, before, &[UNIT]);
    succeed(was, &["systemctl", "start", "nix-grpc-daemon.service"]);
    wait_members(&system(), &WORKERS);
    retry(&[], "scheduler settled", settled);
    assert_eq!(leader(), w);
}

#[test]
fn a_build_whose_stream_is_cut_while_its_client_rests_goes_on() {
    farm_ready();
    // Then the balancer's connections to worker1 carry the build only.
    lead(WORKER2);
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "flap",
            "nix",
            "build",
            "--store",
            // Cuts after which the client attaches again do not count.
            &format!("{}&reschedule-retries=1", envoy()),
            "--eval-store",
            "auto",
            "-f",
            &expr("SLOW"),
            "--argstr",
            "tag",
            "flap",
            "--arg",
            "features",
            r#"["vip"]"#,
        ],
    );
    // A failure here must not leave its build to the next test.
    struct Stop;
    impl Drop for Stop {
        fn drop(&mut self) {
            run(CLIENT, &["systemctl", "kill", "-s", "CONT", "flap"]);
            run(CLIENT, &["systemctl", "stop", "flap"]);
            release_slow();
        }
    }
    let _stop = Stop;
    wait_building("flap");
    assert_eq!(building(), [WORKER1]);
    let ip = env("NGS_WORKER1_IP");
    // The scheduler's line for a build its builder ended.
    let ended = || journal_count(WORKER2, UNIT, "slow-flap.*outcome=CANCELLED");
    let ended0 = ended();
    // The first cut finds the client frozen. After the others the client
    // rests by itself before it asks again, and only its follow keeps the
    // scheduler from ending the build meanwhile.
    for cut in 1..=3 {
        let attached = events(WORKER1, "attached");
        if cut == 1 {
            // Frozen, the client cannot ask for its build again.
            succeed(CLIENT, &["systemctl", "kill", "-s", "STOP", "flap"]);
        }
        // Like a tunnel or proxy on the way resetting the stream.
        succeed(LB, &["ss", "-tK", "dst", &ip, "dport", "=", ":50051"]);
        if cut == 1 {
            // Far longer than a builder takes to see that its call is gone.
            sleep(3);
            succeed(CLIENT, &["systemctl", "kill", "-s", "CONT", "flap"]);
        }
        let mut again = false;
        retry(&[(CLIENT, "flap")], "the client attached again, or the build ended", || {
            again = events(WORKER1, "attached") > attached;
            again || ended() > ended0
        });
        assert_eq!(
            ended(),
            ended0,
            "the builder ended the build while its client rested (cut {cut})"
        );
        assert!(
            again,
            "the client did not attach to its build after cut {cut}"
        );
        assert_eq!(building(), [WORKER1], "the build stopped or moved");
    }
    release_slow();
    wait_unit_done("flap");
    assert_unit_success("flap");
}

/// Until this is dropped, the cache (port 5751) resets worker2's downloads
/// of one NAR as root, which its nix-daemon runs as.
struct NarRefusedOnWorker2(String);

impl NarRefusedOnWorker2 {
    fn new(nar: &str) -> Self {
        let refused = Self(format!("GET /{nar}"));
        for tables in ["iptables", "ip6tables"] {
            succeed(WORKER2, &refused.rule(tables, "-I"));
        }
        refused
    }

    fn rule<'a>(&'a self, tables: &'a str, op: &'a str) -> Vec<&'a str> {
        vec![
            tables,
            op,
            "OUTPUT",
            "-p",
            "tcp",
            "--dport",
            "5751",
            "-m",
            "owner",
            "--uid-owner",
            "0",
            "-m",
            "string",
            "--algo",
            "bm",
            "--string",
            self.0.as_str(),
            "-j",
            "REJECT",
            "--reject-with",
            "tcp-reset",
        ]
    }
}

impl Drop for NarRefusedOnWorker2 {
    fn drop(&mut self) {
        for tables in ["iptables", "ip6tables"] {
            run(WORKER2, &self.rule(tables, "-D"));
        }
    }
}

/// A user that misses an input again after the client built it is placed
/// again, and gets the input once its worker can fetch it: here worker2's
/// download of the rebuilt NAR is reset until worker2 missed it twice. The
/// cache holds the rebuilt input, so the second miss does not name it
/// (src/daemon/main.cc, `missing` only for an input the cache lost): the
/// job is placed again as after any bounce, not built again.
#[test]
fn a_user_that_misses_a_rebuilt_input_again_is_placed_again() {
    farm_ready();
    let (tag, dep) = ("missedagain", expr("DEP"));
    // vip pins it to worker1; copying it there publishes it to niks3.
    let input = succeed(
        CLIENT,
        &[
            "nix-build",
            "--no-out-link",
            "--option",
            "extra-system-features",
            "vip",
            &dep,
            "-A",
            "input",
            "--argstr",
            "tag",
            tag,
            "--arg",
            "features",
            r#"["vip"]"#,
        ],
    )
    .trim()
    .to_string();
    succeed(
        CLIENT,
        &[
            "nix",
            "copy",
            "--no-check-sigs",
            "--to",
            &direct(WORKER1),
            &input,
        ],
    );
    succeed(CLIENT, &["nix-store", "--delete", &input]);
    succeed(WORKER1, &["nix-store", "--delete", &input]);
    let hash = &input["/nix/store/".len()..][..32];
    let url = format!("{}/{hash}.narinfo", env("NGS_NIKS3_URL"));
    let narinfo = succeed(LB, &["curl", "-sf", &url]);
    let nar = narinfo.lines().find_map(|l| l.strip_prefix("URL: "));
    let refused = NarRefusedOnWorker2::new(nar.expect("no URL in the narinfo"));
    lose_nar(&input);
    let missed = || events(WORKER2, "input_not_substitutable");
    let missed0 = missed();
    // The user builds on worker2 alone (w2), the input on worker1 alone (vip).
    let user = format!(
        r#"(import {dep} {{ tag = "{tag}"; features = [ "vip" ]; jobFeatures = [ "w2" ]; }}).job"#
    );
    let o = std::thread::scope(|s| {
        let client = s.spawn(|| {
            run(
                CLIENT,
                &[
                    "nix",
                    "build",
                    "-L",
                    "--no-link",
                    "--store",
                    &envoy(),
                    "--eval-store",
                    "auto",
                    "--impure",
                    "--expr",
                    &user,
                ],
            )
        });
        // Once with the NAR lost, before the input's build; once after it.
        retry(&[], "worker2 missed the input twice", || {
            client.is_finished() || missed() >= missed0 + 2
        });
        drop(refused);
        client.join().expect("the client")
    });
    // Counted before the restart, which starts the counters again.
    let misses = missed() - missed0;
    // nix shuns the cache 60 s on worker2's reset nix-daemon connections:
    // a fresh daemon opens fresh ones, as later tests expect.
    succeed(WORKER2, &["systemctl", "restart", "nix-grpc-daemon.service"]);
    assert_eq!(o.code, 0, "{}", o.combined());
    assert!(
        o.stderr.contains(&format!("farm lacks '{input}'")),
        "{}",
        o.stderr
    );
    assert!(misses >= 2, "worker2 did not miss the input twice");
    assert!(!o.stderr.contains("is still missing on the farm"), "{}", o.stderr);
}

#[test]
fn a_builder_killed_mid_build_sends_the_build_elsewhere() {
    farm_ready();
    spawn_build("killed", "killed");
    wait_building("killed");
    let busy = building()[0];
    succeed(
        busy,
        &["systemctl", "kill", "-s", "KILL", "nix-grpc-daemon.service"],
    );
    // How the stream ends depends on the path to the worker: here a reset,
    // in a farm behind tunnels also CANCELLED. Neither may fail the build.
    release_until_done("killed");
    assert_unit_success("killed");
    restart_daemon(busy);
}

#[test]
fn a_store_query_cut_off_by_a_builder_shutting_down_is_retried() {
    farm_ready();
    let sys = system();
    // The query has to be in flight on the builder that stops.
    let (gone, other) = (leader(), standby());
    succeed(other, &["systemctl", "stop", "nix-grpc-daemon.service"]);
    wait_members(&sys, &[gone]);
    // Socket-activated, so there is one to stop whichever tests ran before.
    succeed(gone, &["systemctl", "start", "nix-daemon.service"]);
    // Every process of the unit: a worker of a newer nix-daemon is a fresh
    // exec, not named nix-daemon, which `pkill -x` passes over.
    succeed(gone, &["systemctl", "kill", "--signal=STOP", "nix-daemon.service"]);
    // QueryMissing, or QueryValidPaths where Nix hands queryMissing its
    // evaluation store: then the client walks the graph itself and sends no
    // QueryMissing.
    let pattern = "event=rpc_start method=Query";
    let before = journal_count(gone, UNIT, pattern);
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "qm",
            "nix",
            "build",
            "--dry-run",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "-f",
            &expr("JOB"),
            "--argstr",
            "tag",
            "qm",
        ],
    );
    retry(&[(CLIENT, "qm")], "the query reached the builder", || {
        journal_count(gone, UNIT, pattern) > before
    });
    // Nothing builds there, so it shuts down at once and cuts the query off.
    succeed(
        gone,
        &["systemctl", "stop", "--no-block", "nix-grpc-daemon.service"],
    );
    succeed(other, &["systemctl", "start", "nix-grpc-daemon.service"]);
    // Stopped, not just stopping: while it deactivates the server still
    // holds the query, and a nix-daemon resumed then answers it.
    wait_until_succeeds(
        gone,
        &[
            "sh",
            "-c",
            "systemctl is-active nix-grpc-daemon.service | grep -qxE 'inactive|failed'",
        ],
    );
    succeed(gone, &["systemctl", "kill", "--signal=CONT", "nix-daemon.service"]);
    wait_unit_done("qm");
    assert_unit_success("qm");
    // The server cancelled the query when it stopped, and the client asked
    // again instead of failing.
    assert_journal(CLIENT, "qm", "Cancelling all calls, retrying");
    restart_daemon(gone);
}

#[test]
fn an_upload_cut_off_after_longer_than_the_restart_grace_is_retried() {
    farm_ready();
    // An upload is answered once niks3 has it, so a stopped niks3 push holds it.
    // Bracketed so pkill does not stop the shell running it. pushFlags come
    // between `push` and `--stdin`; the daemon's own command line names
    // `niks3 push` but not `--stdin`.
    let push = "push .*--[s]tdin";
    for w in WORKERS {
        let path = succeed(
            CLIENT,
            &[
                "sh",
                "-c",
                &format!("echo prime-{} > /tmp/prime && nix-store --add /tmp/prime", w.0),
            ],
        )
        .trim()
        .to_string();
        succeed(
            CLIENT,
            &["nix", "copy", "--no-check-sigs", "--to", &direct(w), &path],
        );
        succeed(w, &["pkill", "-STOP", "-f", push]);
    }
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "held",
            "nix",
            "build",
            "--store",
            &format!("{}&restart-grace=10", envoy()),
            "--eval-store",
            "auto",
            "-f",
            &expr("JOB"),
            "--argstr",
            "tag",
            "held",
        ],
    );
    let uploading = |w: Node| gauge(w, r#"nix_grpc_inflight{kind="AddMultipleToStore"}"#) > 0;
    let mut busy = None;
    retry(&[(CLIENT, "held")], "the derivations are uploading", || {
        busy = WORKERS.into_iter().find(|&w| uploading(w));
        busy.is_some()
    });
    let busy = busy.unwrap();
    // Longer than the client's restart-grace=10 s.
    sleep(15);
    assert!(uploading(busy), "the upload did not wait for niks3");
    // Like the builder's tunnel going away: "reset reason: connection termination".
    let ip = env(&format!("NGS_{}_IP", busy.0.to_uppercase()));
    succeed(LB, &["ss", "-tK", "dst", &ip, "dport", "=", ":50051"]);
    for w in WORKERS {
        succeed(w, &["pkill", "-CONT", "-f", push]);
    }
    wait_unit_done("held");
    assert_unit_success("held");
    // Cut off after the builder took the paths: a reset, no envoy reply.
    assert_journal(CLIENT, "held", ", retrying");
}

/// A drv whose NAR the cache lost still fails at once as missing on workers
/// with disk to spare, and its lease ends.
#[test]
fn a_drv_the_cache_lost_fails_as_missing() {
    farm_ready();
    let drv = instantiate("input", "lostdrv", &[]);
    succeed(CLIENT, &["nix", "copy", "--to", &direct(WORKER1), &drv]);
    succeed(WORKER1, &["nix-store", "--delete", &drv]);
    lose_nar(&drv);
    let done = || WORKERS.into_iter().map(|w| events(w, "done_CANCELLED")).sum::<i64>();
    let before = done();
    let o = run(
        CLIENT,
        &["nix", "build", "--store", &envoy(), "--eval-store", "auto", &format!("{drv}^*")],
    );
    let out = o.combined();
    assert!(o.code != 0 && out.contains("missing: ") && !out.contains("gave up"), "{out}");
    retry(&[], "the lease ended", || done() > before);
}

/// A client-local file, in the client's store.
fn random_source(name: &str) -> String {
    let cmd = format!("head -c 65536 /dev/urandom | base64 > /tmp/{name} && nix store add-file /tmp/{name}");
    succeed(CLIENT, &["sh", "-c", &cmd]).trim().to_string()
}

/// The client's upload of a drv's closure lands on whichever worker the
/// balancer picks, and the drv on worker2, which has no disk to fetch it.
#[test]
fn a_drv_whose_closure_its_worker_has_no_disk_for_is_built_by_the_other() {
    farm_ready();
    let src = random_source("noroom");
    let drv = instantiate("job", "noroom", &["--argstr", "inputPath", &src]);
    built_by_worker1_once_worker2_gave_it_back("noroom", &drv, NoInodes::new);
}

/// `w` with `left` bytes free, until dropped.
struct LowDisk(Node);

impl LowDisk {
    fn leaving(w: Node, left: u64) -> Self {
        let avail = succeed(w, &["df", "--output=avail", "-B1", "/nix/store"]);
        let avail: u64 = avail.lines().last().unwrap().trim().parse().unwrap();
        let size = (avail - left).to_string();
        succeed(w, &["fallocate", "-l", &size, "/nix/.rw-store/fill"]);
        LowDisk(w)
    }
}

impl Drop for LowDisk {
    fn drop(&mut self) {
        succeed(self.0, &["rm", "/nix/.rw-store/fill"]);
        wait_members(&system(), &WORKERS);
    }
}

/// A fetch from the cache bigger than what worker2 has left: worker2 serves
/// it from the cache without storing it, so its disk does not matter.
#[test]
fn a_fetch_bigger_than_what_its_worker_has_left_is_served_from_the_cache() {
    farm_ready();
    let cmd = "head -c 64M /dev/urandom > /tmp/big && nix store add-file /tmp/big";
    let src = succeed(CLIENT, &["sh", "-c", cmd]).trim().to_string();
    succeed(CLIENT, &["nix", "copy", "--to", &direct(WORKER1), &src]);
    let _low = LowDisk::leaving(WORKER2, 32 << 20);
    let store = format!("{}&restart-grace=1", direct(WORKER2));
    let fetch = run(
        CLIENT,
        &["sh", "-c", r#"nix store dump-path --store "$1" "$2" > /dev/null"#, "sh", &store, &src],
    );
    assert_eq!(fetch.code, 0, "{}", fetch.combined());
    fail(WORKER2, &["test", "-e", &src]);
}

/// Worker2 is low on disk but not out of it, and a client pinned to it asks
/// for a path nobody has: absent at once, as with disk to spare.
#[test]
fn a_path_nobody_has_is_absent_on_a_worker_low_on_disk() {
    farm_ready();
    let _low = LowDisk::leaving(WORKER2, 100 << 20);
    let store = format!("{}&restart-grace=1", direct(WORKER2));
    let absent = "/nix/store/00000000000000000000000000000000-absent";
    let o = run(CLIENT, &["nix", "path-info", "--store", &store, absent]);
    assert!(o.code != 0 && o.combined().contains("is not valid"), "{}", o.combined());
}

/// A client that names its lease (`grpc-lease`) is killed while its build
/// waits in the queue: the build is kept for the lease. A Release of that
/// lease (`release-lease=true`) reports the one build it held and ends the
/// keeping at once.
#[test]
fn a_release_ends_the_lease_that_keeps_a_queued_build() {
    farm_ready();
    let lease = "e2e-chain-lease";
    let series = |kind: &str| {
        gauge(
            leader(),
            &format!(
                r#"nix_grpc_sched_system{{features="lease",kind="{kind}",system="{}"}}"#,
                system()
            ),
        )
    };
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "lease",
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "--option",
            "grpc-linger",
            "60",
            "--option",
            "grpc-lease",
            lease,
            "-f",
            &expr("JOB"),
            "--argstr",
            "tag",
            "lease",
            "--arg",
            "features",
            r#"["lease"]"#,
        ],
    );
    retry(&[(CLIENT, "lease")], "the build waits in the queue", || series("queued") > 0);
    succeed(CLIENT, &["systemctl", "kill", "-s", "KILL", "lease"]);
    retry(&[], "the queued build is kept", || series("lingering") > 0);
    let release = format!("{}&release-lease=true", envoy());
    let o = run(
        CLIENT,
        &[
            "nix",
            "store",
            "info",
            "--store",
            &release,
            "--option",
            "grpc-lease",
            lease,
        ],
    );
    let out = o.combined();
    assert!(
        o.code == 0 && out.contains("released lease e2e-chai on ") && out.contains(": 1 builds"),
        "{out}"
    );
    retry(&[], "the released build is forgotten", || {
        series("lingering") == 0
    });
}

/// A builder whose upload call was cut off goes on publishing the paths.
/// The client's retry asks the farm which paths it has by now and sends
/// only the rest: here nothing.
#[test]
fn an_upload_that_landed_after_its_call_was_cut_is_not_sent_again() {
    farm_ready();
    // Uploads to garage hang, so a builder publishes only once this is lifted.
    fn block(op: &str) {
        for ipt in ["iptables", "ip6tables"] {
            succeed(
                LB,
                &[ipt, op, "INPUT", "-i", "eth1", "-p", "tcp", "--dport", "9000", "-j", "DROP"],
            );
        }
    }
    struct Unblock;
    impl Drop for Unblock {
        fn drop(&mut self) {
            block("-D");
        }
    }
    struct Release;
    impl Drop for Release {
        fn drop(&mut self) {
            run(CLIENT, &["systemctl", "kill", "--signal=SIGCONT", "landed"]);
        }
    }
    let src = succeed(
        CLIENT,
        &["sh", "-c", "head -c 1M /dev/urandom > /tmp/landed && nix store add-file /tmp/landed"],
    )
    .trim()
    .to_string();
    let pattern = "event=rpc_start method=AddMultipleToStore";
    let started = || WORKERS.map(|w| journal_count(w, UNIT, pattern)).iter().sum::<u64>();
    block("-I");
    let unblock = Unblock;
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "landed",
            "nix",
            "copy",
            "--to",
            &format!("{}&restart-grace=120", envoy()),
            &src,
        ],
    );
    // Imported: the builder is publishing and has not answered.
    let mut busy = None;
    retry(&[(CLIENT, "landed")], "a builder imported the upload", || {
        busy = WORKERS
            .into_iter()
            .find(|&w| run(w, &["nix-store", "--check-validity", &src]).code == 0);
        busy.is_some()
    });
    let busy = busy.unwrap();
    // The client reads the cut only once the paths are in the cache.
    succeed(CLIENT, &["systemctl", "kill", "--signal=SIGSTOP", "landed"]);
    let release = Release;
    // The balancer's connection that carries the upload, as the builder logged it.
    let calls = journal_matches(busy, UNIT, pattern);
    let peer = calls.last().unwrap().split_whitespace().find(|t| t.starts_with("peer="));
    let sport = format!(":{}", peer.unwrap().rsplit(':').next().unwrap());
    let ip = env(&format!("NGS_{}_IP", busy.0.to_uppercase()));
    let retries = || journal_count(CLIENT, "landed", ", retrying");
    let before = retries();
    succeed(LB, &["ss", "-tK", "dst", &ip, "dport", "=", ":50051", "sport", "=", &sport]);
    let calls = started();
    drop(unblock);
    let cache = env("NGS_NIKS3_URL");
    let query: [&str; 8] =
        ["nix", "path-info", "--store", &cache, "--option", "narinfo-cache-negative-ttl", "0", &src];
    wait_until_succeeds(CLIENT, &query);
    drop(release);
    wait_unit_done("landed");
    assert_unit_success("landed");
    assert!(retries() > before, "the cut did not reach the client");
    assert_eq!(started(), calls, "the retry sent the paths again");
}

const NARINFO_CACHE: &str = "/root/.cache/nix";

/// Worker2's narinfo cache dir takes no new file, and its nix-grpc-daemon
/// starts again so that its pooled nix-daemons start under it.
struct NoNarinfoCache;

impl NoNarinfoCache {
    fn new() -> Self {
        succeed(WORKER2, &["mkdir", "-p", NARINFO_CACHE]);
        succeed(WORKER2, &["mount", "-t", "tmpfs", "-o", "nr_inodes=1", "drvfresh", NARINFO_CACHE]);
        let guard = NoNarinfoCache;
        fail(WORKER2, &["touch", &format!("{NARINFO_CACHE}/probe")]);
        succeed(WORKER2, &["systemctl", "restart", "nix-grpc-daemon.service"]);
        farm_ready();
        guard
    }

    // Room again, for nix-daemons that start from now on.
    fn room(&self) {
        succeed(WORKER2, &["umount", NARINFO_CACHE]);
    }
}

impl Drop for NoNarinfoCache {
    // Later tests get a pool that can substitute, also after a panic.
    fn drop(&mut self) {
        run(WORKER2, &["umount", "-l", NARINFO_CACHE]);
        run(WORKER2, &["systemctl", "restart", "nix-grpc-daemon.service"]);
    }
}

/// A nix-daemon that could not open its narinfo cache keeps no substituter
/// for its lifetime. Worker2's pooled one is such a process after a build
/// there, yet the next build's drv, only in niks3, is fetched once the
/// cache dir has room again.
#[test]
fn a_drv_the_pooled_nix_daemon_cannot_substitute_is_fetched_afresh() {
    farm_ready();
    let dep = expr("DEP");
    let args = [
        &dep[..],
        "--argstr",
        "tag",
        "drvfresh",
        "--arg",
        "features",
        r#"["w2"]"#,
    ];
    let store = envoy();
    let nix_build = |attr: &str| {
        let mut cmd = vec![
            "nix",
            "build",
            "--no-link",
            "--store",
            &store,
            "--eval-store",
            "auto",
            "-f",
        ];
        cmd.extend_from_slice(&args);
        cmd.push(attr);
        run(CLIENT, &cmd)
    };
    let drv = |attr: &str| {
        let mut inst = vec!["nix-instantiate", "-A", attr];
        inst.extend_from_slice(&args);
        succeed(CLIENT, &inst).trim().to_string()
    };
    // On worker2 already, so the build under the mount needs no fetch.
    let input = drv("input");
    succeed(CLIENT, &["nix", "copy", "--no-check-sigs", "--to", &direct(WORKER2), &input]);
    let lack = NoNarinfoCache::new();
    let built = nix_build("input");
    assert_eq!(built.code, 0, "{}", built.combined());
    // A query that may substitute makes the pooled nix-daemon build its
    // substituter list now, under the mount; the pool hands it out next.
    let add = r#"d=$(mktemp -d) && echo drvfresh > "$d/drvfresh" && nix-store --add "$d/drvfresh"; r=$?; rm -r "$d"; exit $r"#;
    let probe = succeed(CLIENT, &["sh", "-c", add]);
    succeed(CLIENT, &["nix", "copy", "-s", "--no-check-sigs", "--to", &direct(WORKER2), probe.trim()]);
    lack.room();
    // Copying it to worker1 publishes it to niks3.
    let job = drv("job");
    succeed(CLIENT, &["nix", "copy", "--no-check-sigs", "--to", &direct(WORKER1), &job]);
    let afresh = events(WORKER2, "drv_fetched_afresh");
    let out = nix_build("job");
    assert_eq!(out.code, 0, "{}", out.combined());
    // The pooled nix-daemon failed, not one the pool opened after room().
    assert!(events(WORKER2, "drv_fetched_afresh") > afresh, "worker2 fetched {job} on its pool");
}

/// A writer's session holds its paths without a nix-daemon connection of its
/// own: after 40 sessions, worker1's nix-daemon serves no more than
/// nix-grpc-daemon's shared pool (16) plus a few calls in flight.
#[test]
fn sessions_hold_paths_without_a_nix_daemon_connection_each() {
    farm_ready();
    let sessions = 40;
    // Without references, so publishing it once is all a session costs.
    let added = succeed(
        WORKER1,
        &["sh", "-c", "echo session-roots > /tmp/held && nix-store --add /tmp/held"],
    );
    let held = added.trim().trim_start_matches("/nix/store/");
    assert!(held.len() < 128, "{held}");
    // A gRPC frame holding QueryValidPathsRequest { paths: [held] }.
    let frame = format!(
        r"\000\000\000\000\{:03o}\012\{:03o}",
        held.len() + 2,
        held.len()
    );
    succeed(CLIENT, &["sh", "-c", r#"printf "$1%s" "$2" > /tmp/query"#, "sh", &frame, held]);
    let send = r#"curl -sf --http2 -o /dev/null -w '%{time_total}' --cacert "$1/ca.pem" --cert "$1/ci.pem" --key "$1/ci.key" \
        -H 'content-type: application/grpc' -H 'te: trailers' -H "$2" \
        --data-binary @/tmp/query https://worker1:50051/nix.remote.NixRemote/QueryValidPaths"#;
    // Ends the sessions, their roots and any connections they hold, also when
    // an assertion fails: a restart alone would keep the roots. Done once the
    // leader counts both workers' slots again, for a next test that reads
    // them: after worker1's new hello, as the leader's slot gauges may still
    // be those from before the restart (exported at most once a second). The
    // leader is the one healthy scheduler of a single look, which may change
    // between looks. A failure while the test's own unwinds is reported, not
    // raised: a second panic would abort the whole binary.
    struct Restart;
    impl Drop for Restart {
        fn drop(&mut self) {
            let cleanup = std::panic::catch_unwind(|| {
                let hello = format!("event=worker_hello addr={}:50051", env("NGS_WORKER1_IP"));
                let before = [WORKER1, WORKER2].map(|w| journal_count(w, UNIT, &hello));
                succeed(
                    WORKER1,
                    &["sh", "-c", "rm -rf /var/lib/nix-grpc-daemon/sessions/*; systemctl restart nix-grpc-daemon"],
                );
                retry(&[], "the leader counts worker1's slots again", || {
                    let (ldr, i) = match unhealthy("sched")[..] {
                        [down] if down == WORKER1 => (WORKER2, 1),
                        [down] if down == WORKER2 => (WORKER1, 0),
                        _ => return false,
                    };
                    sched_workers(ldr) == 2
                        && journal_count(ldr, UNIT, &hello) > before[i]
                        && gauge_sum(ldr, r#"kind="slots""#)
                            == gauge(WORKER1, "nix_grpc_build_slots") + gauge(WORKER2, "nix_grpc_build_slots")
                });
            });
            if let Err(panic) = cleanup {
                if !std::thread::panicking() {
                    std::panic::resume_unwind(panic);
                }
                eprintln!("the sessions test's cleanup failed as well (above)");
            }
        }
    }
    let _restart = Restart;
    let measure = || {
        query(
            WORKER1,
            &[
                "sh",
                "-c",
                r#"d=$(systemctl show -P MainPID nix-daemon.service)
                   echo "connections=$(pgrep -c -P "$d")" \
                        "children_rss_kib=$(ps -o rss= --ppid "$d" | awk '{s += $1} END {print s + 0}')" \
                        "$(grep VmRSS /proc/$(systemctl show -P MainPID nix-grpc-daemon.service)/status)""#,
            ],
        )
        .trim()
        .to_string()
    };
    let connections = |line: &str| -> usize {
        line.split_whitespace()
            .find_map(|f| f.strip_prefix("connections="))
            .and_then(|n| n.parse().ok())
            .unwrap()
    };
    // Publishes it, outside any session.
    succeed(CLIENT, &["sh", "-c", send, "sh", &certs(), "x-no-session: 1"]);
    let before = measure();
    // One at a time: without the fix this stops long before worker1 runs
    // out of memory.
    for k in 1..=sessions {
        let session = format!("x-nix-session: hold-{k}");
        // What a hold costs, against main's in the same test there: the first
        // opens main's session connection, the second reuses it.
        let first = succeed(CLIENT, &["sh", "-c", send, "sh", &certs(), &session]);
        let second = succeed(CLIENT, &["sh", "-c", send, "sh", &certs(), &session]);
        let now = measure();
        eprintln!("QueryValidPaths of session {k}: first {first} s, second {second} s; worker1 {now}");
        assert!(connections(&now) <= 16 + 8, "worker1 after {k} sessions: {now}");
    }
    let after = measure();
    eprintln!("worker1 before {sessions} sessions: {before}; after: {after}");
    let dirs = query(
        WORKER1,
        &["sh", "-c", "ls /var/lib/nix-grpc-daemon/sessions | wc -l"],
    );
    assert!(dirs.trim().parse::<usize>().unwrap() >= sessions, "{dirs}");
}
