"""Relays connections from LISTEN to the nix-daemon socket TARGET, and
appends every byte the clients send to OUT.

With a store path's name in pause, next to OUT, an AddIndirectRoot of a
session's link to that path (src/daemon/session-roots.hh) goes on for the
first session that asks; another session's waits until the file is gone, and
paused says one waits. With "all" after the name, every session's waits."""

import os
import socket
import sys
import threading
import time

listen, target, out = sys.argv[1:4]
lock = threading.Lock()
control = os.path.dirname(out)
# WorkerProto::Op::AddIndirectRoot.
ADD_INDIRECT_ROOT = (12).to_bytes(8, "little")


def hold(data):
    pause = os.path.join(control, "pause")
    try:
        with open(pause) as f:
            name, _, every = f.read().strip().partition(" ")
    except FileNotFoundError:
        return
    at = data.find(ADD_INDIRECT_ROOT)
    end = data.find(("/" + name).encode(), at) if at >= 0 and name else -1
    if end < 0:
        return
    # The link is <state>/sessions/<session>/<name>.
    session = data[:end].rsplit(b"/", 1)[-1]
    passed = os.path.join(control, "passed")
    with lock:
        if every != "all":
            if not os.path.exists(passed):
                with open(passed, "wb") as f:
                    f.write(session)
                return
            with open(passed, "rb") as f:
                if f.read() == session:
                    return
    open(os.path.join(control, "paused"), "w").close()
    while os.path.exists(pause):
        time.sleep(0.1)


def pump(src, dst, record):
    while data := src.recv(65536):
        if record:
            with lock, open(out, "ab") as f:
                f.write(data)
            hold(data)
        dst.sendall(data)
    try:
        dst.shutdown(socket.SHUT_WR)
    except OSError:
        pass


if os.path.exists(listen):
    os.unlink(listen)
server = socket.socket(socket.AF_UNIX)
server.bind(listen)
server.listen(64)
while True:
    client, _ = server.accept()
    daemon = socket.socket(socket.AF_UNIX)
    try:
        daemon.connect(target)
    except OSError as err:
        # nix-daemon is down: this client fails, later ones may not.
        print(f"cannot reach {target}: {err}", file=sys.stderr, flush=True)
        daemon.close()
        client.close()
        continue
    threading.Thread(target=pump, args=(client, daemon, True), daemon=True).start()
    threading.Thread(target=pump, args=(daemon, client, False), daemon=True).start()
