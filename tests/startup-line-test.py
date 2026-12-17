#!/usr/bin/env python3
"""The daemon's startup line names the ports it bound: the gRPC port and the
metrics port of a daemon started on port 0, "activated" for a listener handed
over as systemd hands it, no port for a unix socket, and metrics port 0
without --metrics-listen. A daemon without a writable state directory starts,
and under --sandbox says its holds fail until a restart. A relative
STATE_DIRECTORY, or without one a relative XDG state directory, is refused.

usage: startup-line-test.py <nix-grpc-daemon>
"""

import os
import socket
import sys
import tempfile
import urllib.request

import testdaemon


def fail(msg, log):
    with open(log) as f:
        print(f"FAIL: {msg}\n--- daemon log ---\n{f.read()}")
    return 1


def metrics(port):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=testdaemon.PATIENCE) as resp:
            return b"nix_grpc" in resp.read()
    except OSError:
        return False


def main(daemon, tmp):
    proc, log = testdaemon.start(daemon, tmp, "--listen", "127.0.0.1:0", "--metrics-listen", "127.0.0.1:0")
    try:
        fields = testdaemon.startup(proc, log)
        if fields is None:
            return fail(f"no startup line from the daemon (exit {proc.poll()})", log)
        port, mport = fields.get("port", ""), fields.get("metrics_port", "")
        if not port.isdigit() or int(port) == 0:
            return fail(f"the startup line names no bound gRPC port: {fields}", log)
        sock = testdaemon.connect(int(port))
        if sock is None:
            return fail(f"nothing speaks HTTP/2 on port {port}", log)
        sock.close()
        if not mport.isdigit() or int(mport) == 0:
            return fail(f"the startup line names no bound metrics port: {fields}", log)
        if not metrics(mport):
            return fail(f"no metrics on port {mport}", log)
    finally:
        testdaemon.stop(proc)

    # A listener handed over as systemd does it: descriptor 3, LISTEN_FDS, and
    # LISTEN_PID the daemon's own pid, which sh has before it execs the daemon.
    with socket.create_server(("127.0.0.1", 0)) as handed:
        script = f'export LISTEN_PID=$$ LISTEN_FDS=1; exec "$@" 3<&{handed.fileno()}'
        proc, log = testdaemon.start(daemon, tmp, wrap=["sh", "-c", script, "sh"], pass_fds=[handed.fileno()])
        try:
            fields = testdaemon.startup(proc, log)
            if fields is None:
                return fail(f"no startup line from the daemon with a handed-over listener (exit {proc.poll()})", log)
            if fields.get("port") != "activated":
                return fail(f"a handed-over listener is not port=activated: {fields}", log)
            if fields.get("metrics_port") != "0":
                return fail(f"without --metrics-listen the line does not say metrics_port=0: {fields}", log)
        finally:
            testdaemon.stop(proc)

    # A unix socket has no port; gRPC's number for one is 1.
    path = os.path.join(tmp, "grpc.sock")
    proc, log = testdaemon.start(daemon, tmp, "--listen", f"unix:{path}")
    try:
        fields = testdaemon.startup(proc, log)
        if fields is None:
            return fail(f"no startup line from the daemon on a unix socket (exit {proc.poll()})", log)
        if "port" in fields or not os.path.exists(path):
            return fail(f"a daemon on a unix socket names a port, or bound none: {fields}", log)
    finally:
        testdaemon.stop(proc)

    # Without a writable state directory the daemon still starts: only its
    # holds fail, until the directory is writable. The warning names it as
    # the daemon spells it.
    unwritable = os.path.join(tmp, "unwritable")
    os.mkdir(unwritable, 0o555)
    proc, log = testdaemon.start(
        daemon, tmp, "--listen", "127.0.0.1:0", wrap=["env", f"STATE_DIRECTORY={unwritable}//./state"]
    )
    try:
        if testdaemon.startup(proc, log) is None:
            return fail(f"no startup line without a writable state directory (exit {proc.poll()})", log)
        with open(log) as f:
            text = f.read()
        if f"{unwritable}/state" not in text or "//./" in text:
            return fail("the warning does not name the state directory as the daemon spells it", log)
    finally:
        testdaemon.stop(proc)

    # Under --sandbox the daemon may write the sessions directory only, not the
    # state directory it would go in, so one missing at startup stays missing.
    proc, log = testdaemon.start(
        daemon, tmp, "--listen", "127.0.0.1:0", "--sandbox", wrap=["env", f"STATE_DIRECTORY={unwritable}"]
    )
    try:
        testdaemon.startup(proc, log)
        with open(log) as f:
            if "holds fail until a restart" not in f.read():
                return fail("--sandbox without a sessions directory does not say holds fail until a restart", log)
    finally:
        testdaemon.stop(proc)

    # A relative state directory would depend on where the daemon was started: refused.
    proc, log = testdaemon.start(daemon, tmp, "--listen", "127.0.0.1:0", wrap=["env", "STATE_DIRECTORY=state"])
    try:
        if testdaemon.startup(proc, log) is not None:
            return fail("a relative STATE_DIRECTORY is not refused", log)
        with open(log) as f:
            if "is not an absolute path" not in f.read():
                return fail("a relative STATE_DIRECTORY is refused without saying why", log)
    finally:
        testdaemon.stop(proc)
    # So would a relative XDG state directory, without STATE_DIRECTORY.
    proc, log = testdaemon.start(
        daemon, tmp, "--listen", "127.0.0.1:0",
        wrap=["env", "-u", "STATE_DIRECTORY", "-u", "NIX_STATE_HOME", "XDG_STATE_HOME=state"],
    )
    try:
        if testdaemon.startup(proc, log) is not None:
            return fail("a relative XDG_STATE_HOME is not refused", log)
        with open(log) as f:
            if "is not an absolute path" not in f.read():
                return fail("a relative XDG_STATE_HOME is refused without saying why", log)
    finally:
        testdaemon.stop(proc)
    print(f"PASS: port={port} metrics_port={mport}; handed over: port=activated metrics_port=0; unix: no port; "
          "starts without a writable state directory, and under --sandbox may not write it; refuses a relative one")
    return 0


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        sys.exit(main(sys.argv[1], tmp))
