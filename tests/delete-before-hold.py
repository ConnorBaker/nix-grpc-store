#!/usr/bin/env python3
"""Relays a nix daemon socket and runs a command just before one path's
temp root, or a session link's indirect root, request goes on, once.

usage: delete-before-hold.py LISTEN DAEMON PATH STATUS COMMAND...

The command's exit status is written to STATUS. Each validity query of
that path alone adds a line to STATUS.queries.
"""

import os
import socket
import subprocess
import sys
import threading

listen, daemon, path, status, *command = sys.argv[1:]

# WorkerProto::Op::AddTempRoot, then the path as a string.
ADD_TEMP_ROOT = 11
request = (
    ADD_TEMP_ROOT.to_bytes(8, "little")
    + len(path).to_bytes(8, "little")
    + path.encode()
)
# WorkerProto::Op::AddIndirectRoot of a session's link to that path, which
# the link's name ends with (src/daemon/session-roots.hh).
ADD_INDIRECT_ROOT = 12
link = "/" + os.path.basename(path)


def holds(data: bytes) -> bool:
    if request in data:
        return True
    at = data.find(ADD_INDIRECT_ROOT.to_bytes(8, "little"))
    return at >= 0 and link.encode() in data[at:]
# WorkerProto::Op::QueryValidPaths of a set of that one path.
QUERY_VALID_PATHS = 31
query = (
    QUERY_VALID_PATHS.to_bytes(8, "little")
    + (1).to_bytes(8, "little")
    + len(path).to_bytes(8, "little")
    + path.encode()
)


def copy(source: socket.socket, sink: socket.socket, watch: bool) -> None:
    while data := source.recv(65536):
        if watch:
            with open(status + ".queries", "a") as file:
                file.write("query\n" * data.count(query))
        if watch and holds(data) and not os.path.exists(status):
            code = subprocess.run(command, check=False).returncode
            with open(status, "w") as file:
                file.write(f"{code}\n")
        sink.sendall(data)
    try:
        sink.shutdown(socket.SHUT_WR)
    except OSError:
        pass


server = socket.socket(socket.AF_UNIX)
server.bind(listen)
server.listen()
while True:
    client, _ = server.accept()
    upstream = socket.socket(socket.AF_UNIX)
    upstream.connect(daemon)
    threading.Thread(target=copy, args=(client, upstream, True), daemon=True).start()
    threading.Thread(target=copy, args=(upstream, client, False), daemon=True).start()
