"""Exercise the installed binary with independent Unix socket clients."""

import argparse
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time


def request(address, text):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(10)
        client.connect(os.fspath(address))
        client.sendall(text.encode("ascii") + b"\n")
        with client.makefile("rb") as response:
            return response.readline().decode("ascii").strip()


def wait_ready(address, server):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if server.poll() is not None:
            raise RuntimeError(f"server exited {server.returncode}")
        try:
            return request(address, "PING")
        except (FileNotFoundError, ConnectionRefusedError):
            time.sleep(0.015)
    raise RuntimeError("server did not start")


def exercise(binary, root):
    address = root / "control.sock"
    store = root / "store"

    def serve(extra=()):
        return subprocess.Popen(
            [binary, "serve", "--db", store, "--socket", address, "--segment-bytes", "4096", *extra],
            stdout=subprocess.DEVNULL,
        )

    server = serve()
    updated = threading.Event()
    released = threading.Event()
    writer_result = []

    def independent_writer():
        try:
            for number in range(1, 7):
                writer_result.append(request(address, f"PUT 61 {number:02x}" + "ab" * 2500))
                if number == 3:
                    updated.set()
                    if not released.wait(10):
                        raise TimeoutError("snapshot reader did not release writer checkpoint")
        except Exception as error:
            writer_result.append(error)
            updated.set()

    try:
        pong = wait_ready(address, server)
        assert pong == f"OK PONG {server.pid}", pong
        initial = "fa" * 5000
        assert request(address, "BATCH 2 61 " + initial + " 62 55") == "OK COMMIT 1"
        _, _, token, sequence = request(address, "OPEN").split()
        assert sequence == "1"
        writer = threading.Thread(target=independent_writer)
        writer.start()
        try:
            assert updated.wait(12), writer_result
            assert len(writer_result) >= 3 and writer_result[2] == "OK COMMIT 4", writer_result
            assert request(address, f"GET 61 {token}") == f"OK VALUE 1 {initial}"
            assert request(address, f"RANGE 61 0 8 {token}") == f"OK RANGE 1 {'fa' * 8}"
            answer = request(address, "CLEAN 32")
            assert answer.startswith("OK CLEAN ") and "pinned=1" in answer, answer
            assert request(address, f"GET 61 {token}") == f"OK VALUE 1 {initial}"
            assert request(address, f"RANGE 61 4992 8 {token}") == f"OK RANGE 1 {'fa' * 8}"
        finally:
            released.set()
            writer.join(timeout=12)
        assert writer_result == [f"OK COMMIT {i}" for i in range(2, 8)], writer_result
        assert request(address, "RANGE 61 0 1") == "OK RANGE 7 06"
        assert request(address, "RANGE 61 1 4") == "OK RANGE 7 abababab"
        assert request(address, "RANGE 61 2501 0") == "OK RANGE 7 _"
        assert request(address, "RANGE 61 2500 2").startswith("ERR invalid ")
        assert request(address, "RANGE 61 2502 0").startswith("ERR invalid ")
        assert request(address, "RANGE 62 0 1") == "OK RANGE 1 55"
        assert request(address, "RANGE 63 0 1") == "OK ABSENT"
        assert request(address, "PING") == pong
        assert request(address, f"CLOSE {token}") == f"OK CLOSED {token}"
        assert request(address, "CLEAN 32").startswith("OK CLEAN ")
        assert not (store / "values" / "00000000000000000001.vlog").exists()
    finally:
        if server.poll() is None:
            server.terminate()
        server.wait(timeout=10)

    crash = serve(("--stop-at", "wal-synced"))
    try:
        wait_ready(address, crash)
        assert request(address, "BATCH 2 78 0a 62 -") == ""
        assert crash.wait(timeout=10) == 86
    finally:
        if crash.poll() is None:
            crash.kill()
            crash.wait(timeout=10)

    server = serve()
    try:
        wait_ready(address, server)
        assert request(address, "GET 78") == "OK VALUE 8 0a"
        assert request(address, "GET 62") == "OK DELETED 8"
        assert request(address, "VERIFY").startswith("OK VERIFY sequence=8 ")
    finally:
        if server.poll() is None:
            server.terminate()
        server.wait(timeout=10)

    audit = subprocess.run(
        [binary, "audit", "--db", store, "--journal-frames", "4", "--output", "tsv"],
        capture_output=True, text=True, check=True, timeout=30,
    ).stdout
    assert "stat\tsequence\t8\n" in audit, audit
    print("independent reader, writer, value files, WAL exit and restart verified")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="ww-public-") as temporary:
        exercise(args.binary.resolve(), Path(temporary))


if __name__ == "__main__":
    main()
