# A node that is its own scheduler's only builder, as the module sets one up
# by default: both roles, socket-activated. Switches between this
# configuration and its specialisations reload the unit while a build runs,
# see src/daemon/takeover.hh and tests/e2e/handover.rs.
{
  pkgs,
  nixPkgs,
  module,
  e2eTests,
  # The daemon of a rollback, one that predates the links between
  # generations: runs handover::chain alone, with the specialisation `old`.
  oldDaemon ? null,
}:

let
  # Says when it starts, so the test knows the build is under way and how
  # often it ran, and if `hold`, runs until the test writes a line to the
  # fifo `release` in its build directory.
  slowExpr = pkgs.writeText "slow.nix" ''
    { tag, hold ? true }:
    derivation {
      name = "slow-''${tag}";
      system = builtins.currentSystem;
      builder = "/bin/sh";
      PATH = builtins.storePath "${pkgs.coreutils}" + "/bin";
      args = [ "-c" "mkfifo release; echo SLOW-STARTED-''${tag} >&2; ''${if hold then "read x < release" else ":"}; echo ''${tag} > $out" ];
    }
  '';
  # For tests/e2e/handover.rs's inputs the garbage collector takes between a
  # client's plan and the build that needs them: `input`, fixed-output like a
  # fetched crate, which the test builds on the node before the client plans;
  # and `consumer`, of it and of a slow build, so the consumer starts only
  # once the test releases that build.
  gcExpr = pkgs.writeText "gc.nix" ''
    { tag }:
    let
      PATH = builtins.storePath "${pkgs.coreutils}" + "/bin";
      input = derivation {
        name = "gc-input-''${tag}";
        system = builtins.currentSystem;
        builder = "/bin/sh";
        inherit PATH;
        args = [ "-c" "echo GC-INPUT-BUILT-''${tag} >&2; printf %s ''${tag} > $out" ];
        outputHashMode = "flat";
        outputHashAlgo = "sha256";
        outputHash = builtins.hashString "sha256" tag;
      };
      gate = import ${slowExpr} { tag = "''${tag}-gate"; };
    in
    {
      inherit input;
      consumer = derivation {
        name = "gc-consumer-''${tag}";
        system = builtins.currentSystem;
        builder = "/bin/sh";
        inherit PATH;
        args = [ "-c" "cat ''${input} ''${gate} > $out" ];
      };
    }
  '';
in
pkgs.testers.runNixOSTest {
  name = if oldDaemon == null then "nix-grpc-handover" else "nix-grpc-handover-chain";
  globalTimeout = 900;

  # For the vsock device the agent of tests/e2e listens on.
  sshBackdoor.enable = true;
  defaults.imports = [ (import ./lib/e2e-agent.nix { inherit e2eTests; }) ];

  nodes.machine =
    { config, lib, ... }:
    {
      imports = [ module ];

      virtualisation.memorySize = 2048;
      # A session holds each path with two files on this disk, its link and
      # the link's gcroots/auto registration: tests/e2e/handover.rs's gc race
      # holds PATHS = 40000, so 80000 inodes. mkfs.ext4's default ratio, one
      # inode per 16 KiB, gives 64 per MiB: the default 1024 MiB has 65536.
      # 3072 MiB has 196608, the 80000 plus more than the default's count.
      virtualisation.diskSize = 3072;
      virtualisation.cores = 2;

      nix.package = nixPkgs.nix-everything;
      nix.settings = {
        experimental-features = [ "nix-command" ];
        substituters = lib.mkForce [ ];
      };
      system.extraDependencies = [ pkgs.coreutils ];
      # curl reads the metrics, python3 opens the fifo without blocking.
      environment.systemPackages = [
        pkgs.curl
        pkgs.python3
      ];

      programs.nix-grpc-store.enable = true;
      services.nix-grpc-daemon = {
        enable = true;
        listen = "[::]:50051";
        trustClients = true;
        # The VM disk is small.
        minFree = "0";
        # The first test fills the node with two builds.
        maxJobs = 2;
        package = config.programs.nix-grpc-store.package;
        # The old process has to free the port for its successor.
        metricsListen = "127.0.0.1:9464";
      };

      specialisation = {
        # The same daemon under another store path, so the unit changes and
        # the process that serves afterwards can be told apart by its
        # executable.
        next.configuration =
          { config, lib, ... }:
          {
            services.nix-grpc-daemon.package = lib.mkForce (
              pkgs.runCommand "nix-grpc-daemon-next" { meta.mainProgram = "nix-grpc-daemon"; } ''
                install -Dm755 ${lib.getExe' config.programs.nix-grpc-store.package "nix-grpc-daemon"} $out/bin/nix-grpc-daemon
              ''
            );
          };
        # Fails to start once it has the sockets: systemd's socket already
        # holds the metrics port.
        broken.configuration.services.nix-grpc-daemon.metricsListen = lib.mkForce "127.0.0.1:50051";
        # systemd gives a reload 5 s.
        quick-timeout.configuration.systemd.services.nix-grpc-daemon.serviceConfig.TimeoutStartSec = "5s";
        # Lets a session's paths go 60 s after its last call
        # (tests/e2e/handover.rs SESSION_TTL).
        short-sessions.configuration.services.nix-grpc-daemon.extraFlags = [
          "--session-ttl"
          "60"
        ];
        # Idles out 20 s after its last call.
        idle.configuration.services.nix-grpc-daemon.idleTimeout = lib.mkForce 20;
      }
      // lib.optionalAttrs (oldDaemon != null) {
        # A rollback to a daemon that predates the links between generations.
        old.configuration.services.nix-grpc-daemon.package = lib.mkForce oldDaemon;
      };
    };

  testScript =
    { nodes, ... }:
    ''
      ${import ./lib/e2e.nix { inherit e2eTests; }}
      machine.wait_for_unit("nix-daemon.socket")
      machine.wait_for_unit("nix-grpc-daemon.socket")

      run_e2e(
          {"machine": machine},
          {"NGS_SLOW_EXPR": "${slowExpr}", "NGS_GC_EXPR": "${gcExpr}", "NGS_BASE_SYSTEM": "${nodes.machine.system.build.toplevel}", "NGS_OLD_DAEMON": "${toString oldDaemon}"},
          ${if oldDaemon == null then ''"handover::", "--skip", "handover::chain::",'' else ''"handover::chain::",''}
          "--test-threads=1",
      )
    '';
}
