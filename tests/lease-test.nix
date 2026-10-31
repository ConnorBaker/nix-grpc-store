# NixOS VM test of a chain of time-bounded clients through a Tribuchet
# farm's path: contrib/build-client.sh on a client, its nix-daemon and
# grpc:// build hook, this scheduler on the hub, the hub's nix-daemon,
# Tribuchet's `tribuchet attach` and hub, and a Tribuchet worker with one
# slot. The hub's nix-grpc-store builder takes one job, so that a chain's
# build waits in the scheduler's own queue.
#
# The test ends each of the chain's clients as its CLIENT_S bound would
# (timeout's SIGALRM: it exits 124 and the next follows), and holds the
# next one in its gap before it reaches the scheduler (a `nix` that waits
# for the test's word before every build but the first) until the gap has
# outlasted the scheduler's 60 s hold for a client's return.
# (A) A chain's first link leaves while a blocker holds the slot and a
# rival waits behind it; the slot frees in the gap and goes to the rival,
# since nobody is there to take the chain's; the next link is back and
# gets the next slot ahead of a build that came in the gap, where without
# the linger the chain's build is forgotten and comes back behind that one.
# (B) An untrusted user's chain declares a lease that the client's
# nix-daemon drops: its build is kept for no lease, only for the
# scheduler's hold for a client's return, which every broken stream gets:
# with its next link held in its gap, the hold ends (hold_expired) before
# any revoke.
# Kept running builds across a gap, and a release that ends a running
# build, need a client that keeps its leased builds on an interrupt; they
# are not tested here.
{
  # Tribuchet's package and NixOS module.
  tribuchet,
  nixosModule,
  # Tribuchet's nix/tests/cancel.nix: a build that logs for a while.
  slowBuild,
  # nix-grpc-store's source.
  nixGrpcStore,
  # Its unit tests run as it builds; a mutant's are expected to fail.
  unitTests ? true,
}:
{ pkgs, lib, ... }:
let
  build = name: seconds: ''
    import ${slowBuild} {
      bash = "${pkgs.bash}";
      name = "${name}";
      seconds = ${toString seconds};
    }
  '';
  # As slowBuild's builds, but it logs about once a second until the test
  # sends its builder SIGUSR1: the inner shell (a read of a pipe it holds
  # open itself, paced by read -t, which takes no CPU) dies of it, and the
  # builder, which ignores it, writes $out.
  held = name: ''
    derivation {
      name = "tt-${name}";
      system = "x86_64-linux";
      builder = builtins.storePath "${pkgs.bash}" + "/bin/bash";
      args = [ "-c" "trap : USR1; echo ${name}-marker-running >&2; : | { exec 3<>/proc/self/fd/0; while :; do read -t 1 -u 3 x; echo still running >&2; done; }; echo ${name}-done > $out" ];
    }
  '';
  # Daemon and plugin, against the Nix that loads the plugin.
  nixGrpcStoreFor =
    nix:
    let
      package = (pkgs.callPackage "${nixGrpcStore}/nix/packages" { nixPackages = nix.libs; }).default;
    in
    if unitTests then package else package.overrideAttrs { doCheck = false; };
in
{
  name = "tribuchet-lease-queue";
  globalTimeout = 900;
  defaults.documentation.enable = false;

  nodes = {
    hub =
      { config, ... }:
      {
        imports = [
          nixosModule
          "${nixGrpcStore}/nixos/server.nix"
        ];
        environment.systemPackages = [ tribuchet ];
        networking.firewall.allowedTCPPorts = [
          7437
          50051
        ];
        virtualisation.writableStore = true;
        virtualisation.memorySize = 2048;
        virtualisation.additionalPaths = [ pkgs.bash ];
        nix.settings = {
          substituters = lib.mkForce [ ];
          max-jobs = 8;
        };
        services.tribuchet-hub = {
          enable = true;
          externalBuilders = {
            enable = true;
            systems = [ "x86_64-linux" ];
          };
          package = tribuchet;
        };
        systemd.sockets.tribuchet-hub.wantedBy = lib.mkForce [ ];
        systemd.services.tribuchet-hub.wantedBy = lib.mkForce [ ];
        # The scheduler and its only builder, on the hub's host.
        services.nix-grpc-daemon = {
          enable = true;
          package = nixGrpcStoreFor config.nix.package;
          listen = "[::]:50051";
          idleTimeout = null;
          trustClients = true;
          workerName = "hub";
          minFree = "0";
          maxJobs = 1;
          # event=want: the test waits for a build to be in its queue.
          logLevel = "debug";
        };
      };

    worker =
      { ... }:
      {
        environment.systemPackages = [ tribuchet ];
        virtualisation.useNixStoreImage = true;
        virtualisation.writableStore = true;
        virtualisation.memorySize = 2048;
        virtualisation.cores = 2;
        imports = [ nixosModule ];
        services.tribuchet-worker = {
          enable = true;
          package = tribuchet;
          agents = 1;
          keyFile = "/etc/tribuchet/tls/worker.key";
          settings = {
            hub = "https://hub:7437";
            cert = "/etc/tribuchet/tls/worker.crt";
            ca-cert = "/etc/tribuchet/tls/ca.crt";
            max-jobs = 1;
          };
        };
        systemd.services.tribuchet-worker.wantedBy = lib.mkForce [ ];
      };

    client =
      { config, nodes, ... }:
      {
        imports = [ "${nixGrpcStore}/nixos/client.nix" ];
        # One Nix, so that one build of nix-grpc-store serves both ends.
        nix.package = nodes.hub.nix.package;
        programs.nix-grpc-store = {
          enable = true;
          package = nixGrpcStoreFor config.nix.package;
        };
        nix.distributedBuilds = true;
        nix.buildMachines = [
          {
            hostName = "grpc://hub:50051?insecure=1&connect-timeout=5";
            protocol = null;
            systems = [ "x86_64-linux" ];
            maxJobs = 4;
          }
        ];
        nix.settings = {
          substituters = lib.mkForce [ ];
          experimental-features = [ "nix-command" ];
          # Only a trusted user's grpc-linger reaches the build hook.
          trusted-users = [
            "root"
            "alice"
          ];
        };
        users.users.alice.isNormalUser = true;
        # Not trusted: the client's nix-daemon drops the grpc-linger it sets.
        users.users.bob.isNormalUser = true;
        environment.systemPackages = [
          pkgs.python3
          pkgs.zstd
        ];
        virtualisation.writableStore = true;
        virtualisation.memorySize = 1536;
        virtualisation.additionalPaths = [ pkgs.bash ];
        # These end by themselves; nothing checks how long they run.
        environment.etc."tt/qchain.nix".text = build "qchain" 15;
        environment.etc."tt/late.nix".text = build "late" 10;
        environment.etc."tt/bob.nix".text = held "bob";
        environment.etc."tt/blocker.nix".text = held "blocker";
        environment.etc."tt/rival.nix".text = held "rival";
        environment.etc."tt/build-client.sh".source = ../contrib/build-client.sh;
        environment.etc."tt/gap/nix" = {
          mode = "0755";
          text = ''
            #!${pkgs.runtimeShell}
            # Each build but the first waits in its gap for the test's word:
            # a line it writes into the fifo $HOME/gap.
            if [ "$1" = build ]; then
              if [ -e "$HOME/gap-started" ]; then read -r _ < "$HOME/gap"; else mkfifo "$HOME/gap"; fi
              touch "$HOME/gap-started"
            fi
            exec ${config.nix.package}/bin/nix "$@"
          '';
        };
      };
  };

  testScript = ''
    ${import ./lib/waits.nix}
    import json
    import re

    def wait_journal(m, unit, *patterns, more_than=0, clients=()):
        # Line more_than + 1 of unit's journal that matches every pattern
        # (EREs; colour escapes dropped), looked for again each second; once
        # a client (see wait_until) is gone, the journal has the last look.
        cmd = f"journalctl -a -o cat -u {unit} | sed 's/\\x1b\\[[0-9;]*m//g'"
        cmd += "".join(f" | grep -E -- {shlex.quote(p)}" for p in patterns) + " | wc -l"
        def seen():
            return int(m.execute(cmd, timeout=None)[1].strip() or 0) > more_than
        wait_until(f"line {more_than + 1} with {patterns} in {unit} on {m.name}", seen, clients)

    failures = []

    def check(ok, what):
        if not ok:
            failures.append(what)
            print(f"FAILED: {what}")

    ansi = re.compile(r"\x1b\[[0-9;]*m")

    def lines(machine, unit, *needles):
        # Filtered in the VM: a whole journal read through the driver's
        # shell can come back with chunks missing (the worker's "build
        # resumed" once read 0 here). The hub's and the worker's lines
        # colour each field's name and `=`; stripped first.
        grep = "".join(f" | grep -F -e {shlex.quote(n)}" for n in needles)
        return machine.succeed(
            f"journalctl -a -u {unit} --no-pager -o cat | sed 's/\\x1b\\[[0-9;]*m//g'{grep} || true"
        ).splitlines()

    def running(name):
        # [g]: pgrep must not match the shell that runs it
        return f"pgrep -f '{name}-marker-runnin[g]'"

    def release(name, unit):
        # a held build ends: its builder takes SIGUSR1 (the leading space:
        # a name must not match a longer one); `unit` on the client waits for it
        wait_succeeds(worker, f"pkill -USR1 -f ' {name}-marker-runnin[g]'", clients=[(client, unit)])

    def end_link(path, unit, n, user="alice"):
        # The running link ends as its CLIENT_S bound would end it, by
        # timeout's SIGALRM: it exits 124, and the next one follows into its
        # gap. Then its record is written.
        client.succeed(f"pkill -ALRM -u {user} -x timeout")
        wait_succeeds(client, f"[ $(wc -l < {path}/clients.jsonl) -ge {n} ]", clients=[(client, unit)])

    # The scheduler's hold for a client's return (src/daemon/scheduler.hh,
    # Core::holdMs), which every broken stream gets.
    grace_s = 60
    gap_word = "import os, sys; fd = os.open(sys.argv[1], os.O_WRONLY | os.O_NONBLOCK); os.write(fd, b'go\\n')"

    def end_gap(home, unit, began):
        # A lower bound: the gap outlasts the hold, so that only the
        # linger can have kept the build. Then the next link, which reads
        # $HOME/gap in its gap, gets a line and goes on: the open (no
        # reader: ENXIO) succeeds once it waits there.
        time.sleep(max(0.0, grace_s + 5 - (time.monotonic() - began)))
        wait_succeeds(client, f"python3 -c {shlex.quote(gap_word)} {home}/gap", clients=[(client, unit)])

    start_all()
    for m in [hub, worker, client]:
        wait_unit(m, "multi-user.target")

    with subtest("certificates and registration"):
        hub.succeed("tribuchet ca init --dir /root/ca")
        hub.succeed("tribuchet ca issue hub --dir /root/ca")
        hub.succeed("tribuchet ca issue worker --dir /root/ca")
        hub.succeed("mkdir -p /etc/tribuchet/ca")
        hub.succeed("cp /root/ca/hub.crt /root/ca/hub.key /root/ca/ca.crt /etc/tribuchet/ca/")
        worker.succeed("mkdir -p /etc/tribuchet/tls")
        for f in ["worker.crt", "worker.key", "ca.crt"]:
            pem = hub.succeed(f"cat /root/ca/{f}")
            worker.succeed(f"cat > /etc/tribuchet/tls/{f} << 'PEMEOF'\n{pem}PEMEOF")
        worker.succeed("chmod 600 /etc/tribuchet/tls/worker.key")
        hub.succeed("systemctl start tribuchet-hub.socket tribuchet-hub")
        worker.succeed("systemctl start tribuchet-worker")
        wait_succeeds(hub, "journalctl -u tribuchet-hub | grep -q 'worker registered'", clients=[(worker, "tribuchet-worker")])
        wait_unit(hub, "nix-grpc-daemon.service")
        wait_listening(hub, 50051)

    def of(name, *needles):
        return len(lines(hub, "nix-grpc-daemon", *needles, f"tt-{name}"))

    def first(unit, machine, needle, name):
        found = [i for i, line in enumerate(lines(machine, unit, needle)) if f"tt-{name}" in line]
        return found[0] if found else None

    def chain_of(user, name, client_s, extra="", gap=False):
        path = "/etc/tt/gap:/run/current-system/sw/bin" if gap else "/run/current-system/sw/bin"
        drv = client.succeed(f"nix-instantiate /etc/tt/{name}.nix").strip()
        client.succeed(
            f"systemd-run --unit={name}-chain --uid={user} --setenv=HOME=/home/{user} --setenv=PATH={path}"
            f" --setenv=CLIENT_S={client_s} {extra} bash /etc/tt/build-client.sh /home/{user}/{name} {drv}"
        )
        return f"/home/{user}/{name}"

    def root_build(name):
        # remote only: it takes the scheduler's slot, never the client's own
        client.succeed(f"systemd-run --unit={name} nix-build /etc/tt/{name}.nix --no-out-link --max-jobs 0")

    # Links that run until the test ends them (CLIENT_S at its most, a
    # product input), builds with no time limit (RUNNING_S=0, Nix's
    # `--timeout 0`), a budget for following that no run reaches
    # (QUEUE_S, a day), and a release asked for as long as
    # build-client.sh allows (RELEASE_S at its most, 600): none decides
    # an outcome.
    unbounded = "--setenv=QUEUE_S=86400 --setenv=RUNNING_S=0 --setenv=RELEASE_S=600"

    with subtest("(A) a gap while the chain's build waits in the scheduler's own queue"):
        root_build("blocker")
        wait_succeeds(worker, running("blocker"), clients=[(client, "blocker")])
        qchain = chain_of("alice", "qchain", 600, unbounded, gap=True)
        # the chain's build in the scheduler's queue, then the rival behind it
        wait_journal(hub, "nix-grpc-daemon", "event=want ", "tt-qchain", clients=[(client, "qchain-chain")])
        root_build("rival")
        wait_journal(hub, "nix-grpc-daemon", "event=want ", "tt-rival", clients=[(client, "rival")])
        end_link(qchain, "qchain-chain", 1)
        # kept (event=lingering); without the linger, forgotten without
        # a word, and the test waits here
        wait_journal(hub, "nix-grpc-daemon", "event=lingering ", "tt-qchain", clients=[(client, "qchain-chain")])
        gap = time.monotonic()
        kept = lines(hub, "nix-grpc-daemon", "event=lingering", "tt-qchain")
        print(f"in the gap: {kept}")
        check(any("state=queued" in k for k in kept), f"the chain's build was not kept in the scheduler's queue: {kept}")
        # free the slot in the gap: the blocker's client and builder go
        client.succeed("systemctl kill --signal=SIGKILL blocker")
        worker.execute("pkill -KILL -f 'blocker-marker-runnin[g]'", timeout=None)
        wait_until("the rival to get the freed slot", lambda: first("tribuchet-hub", hub, "queueing build", "rival") is not None, clients=[(client, "rival")])
        # a build that comes in the gap, once the slot is gone, into the
        # scheduler's queue
        root_build("late")
        wait_journal(hub, "nix-grpc-daemon", "event=want ", "tt-late", clients=[(client, "late")])
        check(
            first("tribuchet-hub", hub, "queueing build", "qchain") is None,
            "the chain's build was placed with no client there to take it",
        )
        end_gap("/home/alice", "qchain-chain", gap)
        wait_journal(hub, "nix-grpc-daemon", "event=linger_followed ", "tt-qchain", clients=[(client, "qchain-chain")])
        # the next slot frees with the chain's link back
        release("rival", "rival")
        wait_succeeds(client, f"test -s {qchain}/status.json", clients=[(client, "qchain-chain")])
        status = json.loads(client.succeed(f"cat {qchain}/status.json"))
        q, late = first("tribuchet-hub", hub, "queueing build", "qchain"), first("tribuchet-hub", hub, "queueing build", "late")
        followed = re.findall(r"idle_s=(\d+)", "\n".join(lines(hub, "nix-grpc-daemon", "event=linger_followed", "tt-qchain")))
        print(f"status {status}; queueing order: qchain {q}, late {late}; followed {followed}")
        check(status["exit"] == 0, f"the chain did not get its build: {status}")
        check(followed and int(followed[0]) >= grace_s + 4, f"the next link did not follow the kept build after the gap: {followed}")
        check(q is not None and (late is None or q < late), f"the chain's build lost its place to a build that came in the gap: qchain {q}, late {late}")
        wait_until("late ended", lambda: ended(client, "late"))

    with subtest("(B) an untrusted user's linger is dropped: its build is kept for the hold only"):
        bob = chain_of("bob", "bob", 600, unbounded, gap=True)
        wait_succeeds(worker, running("bob"), clients=[(client, "bob-chain")])
        end_link(bob, "bob-chain", 1, user="bob")
        # The hold ends with the next link held in its gap: the build
        # was kept (not revoked as the link left), then let go with no
        # lease's linger (no event=lingering), by the hold's end.
        ends = "event=(hold_expired|linger_expired|revoked_running) "
        wait_journal(hub, "nix-grpc-daemon", ends, "tt-bob", clients=[(client, "bob-chain")])
        seq = [line for line in lines(hub, "nix-grpc-daemon", "tt-bob") if re.search(ends, line)]
        print(f"bob: {seq}")
        check("event=hold_expired " in seq[0], f"an untrusted user's build was not kept for the hold, and let go at its end: {seq}")
        check(of("bob", "event=lingering") == 0, "an untrusted user's build was kept for a linger")
        dropped_note = ansi.sub("", client.succeed(f"cat {bob}/client-1.log"))
        check(
            "ignoring the client-specified setting 'grpc-linger'" in dropped_note
            and "ignoring the client-specified setting 'grpc-lease'" in dropped_note,
            "the client's nix-daemon did not drop bob's grpc-linger and grpc-lease",
        )
        # the next link builds it again: released until the chain ends
        wait_succeeds(client, f"python3 -c {shlex.quote(gap_word)} /home/bob/gap", clients=[(client, "bob-chain")])

        def bob_done():
            worker.execute("pkill -USR1 -f ' bob-marker-runnin[g]'", timeout=None)
            return client.execute(f"test -s {bob}/status.json", timeout=None)[0] == 0

        wait_until("bob's chain to end", bob_done, clients=[(client, "bob-chain")])
        assert not failures, "; ".join(failures)
  '';
}
