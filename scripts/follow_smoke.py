"""End-to-end verification for WalWeave's ordered follow/cursor feature.

Drives the real Unix-socket protocol with a fresh connection per command (so
every ``FOLLOW NEXT`` after the first genuinely runs on a reconnect), exercises
the pin-until-ack guarantee across overwrite + compaction + cleaning, and checks
that a cursor past the retention range receives an explicit ``ERR gap`` instead
of a jump to the latest commit. Also exercises the ``walweave follow`` CLI.
"""

import argparse
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def request(address, text, timeout=20):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(timeout)
        client.connect(os.fspath(address))
        client.sendall(text.encode("ascii") + b"\n")
        with client.makefile("rb") as reader:
            line = reader.readline()
    return line.decode("ascii").strip()


def wait_ready(address, server):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if server.poll() is not None:
            raise RuntimeError(f"server exited early with {server.returncode}")
        try:
            reply = request(address, "PING")
        except (FileNotFoundError, ConnectionRefusedError, ConnectionResetError):
            time.sleep(0.02)
            continue
        assert reply == f"OK PONG {server.pid}", reply
        return
    raise RuntimeError("server did not become ready")


def parse_commit(line):
    """Parse `OK FOLLOW COMMIT seq count key value ...` into a list of pairs."""
    tokens = line.split()
    assert tokens[:3] == ["OK", "FOLLOW", "COMMIT"], line
    sequence = int(tokens[3])
    count = int(tokens[4])
    changes = []
    pos = 5
    for _ in range(count):
        key = tokens[pos]
        value = tokens[pos + 1]
        pos += 2
        changes.append((key, value))
    assert pos == len(tokens), line
    return sequence, changes


def start_server(binary, root, name="control.sock"):
    root = Path(root)
    store = root / "store"
    address = root / name
    server = subprocess.Popen(
        [binary, "serve", "--db", store, "--socket", address, "--segment-bytes", "4096"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        wait_ready(address, server)
    except Exception:
        server.kill()
        print(server.stderr.read().decode(), file=sys.stderr)
        raise
    return server, address, store


def stop_server(server):
    if server.poll() is None:
        server.terminate()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=10)


def scenario_pin_and_gap(binary, root):
    server, address, store = start_server(binary, root / "main")
    try:
        old_a = bytes([0xA5]) * 3000
        old_b = b"old-bytes"
        old_a_hex = old_a.hex()
        old_b_hex = old_b.hex()

        answer = request(address, f"BATCH 2 61 {old_a_hex} 62 {old_b_hex}")
        assert answer == "OK COMMIT 1", answer

        opened = request(address, "FOLLOW OPEN 0")
        parts = opened.split()
        assert parts[:4] == ["OK", "FOLLOW", "OPEN", parts[3]], opened
        token = int(parts[3])
        assert parts[4] == "0" and parts[5] == "1", opened

        status = request(address, "FOLLOW STATUS")
        assert status == f"OK FOLLOW STATUS sequence=1 leases=1", status
        listing = request(address, "FOLLOW LIST")
        assert listing.startswith(f"OK FOLLOW LIST 1 {token}:0:0"), listing

        # First read of commit 1 on connection one.
        line = request(address, f"FOLLOW NEXT {token}")
        sequence, changes = parse_commit(line)
        assert sequence == 1 and len(changes) == 2, line
        assert changes[0] == ("61", old_a_hex), changes
        assert changes[1] == ("62", old_b_hex), changes

        # Drop the connection (request() closes the socket) and reconnect with
        # the same token before acknowledging: commit 1 must be redelivered.
        line = request(address, f"FOLLOW NEXT {token}")
        sequence, changes = parse_commit(line)
        assert sequence == 1, line
        assert changes[0] == ("61", old_a_hex) and changes[1] == ("62", old_b_hex), changes

        # Source keeps committing, overwriting key 61 every time and mixing a
        # deletion and an extra key into batches.
        assert request(address, f"BATCH 1 61 {(bytes([2]) * 3000).hex()}") == "OK COMMIT 2"
        assert request(address, f"BATCH 2 61 {(bytes([3]) * 3000).hex()} 62 -") == "OK COMMIT 3"
        assert request(address, f"BATCH 2 61 {(bytes([4]) * 3000).hex()} 63 73696465") == "OK COMMIT 4"
        assert request(address, f"BATCH 1 61 {(bytes([5]) * 3000).hex()}") == "OK COMMIT 5"
        assert request(address, f"BATCH 1 61 {(bytes([6]) * 3000).hex()}") == "OK COMMIT 6"

        assert request(address, "FLUSH").startswith("OK FLUSH "), "flush failed"
        assert request(address, "COMPACT").startswith("OK COMPACT "), "compact failed"
        for _ in range(8):
            answer = request(address, "CLEAN 256")
            assert answer.startswith("OK CLEAN "), answer
            fields = dict(item.split("=", 1) for item in answer.split()[2:] if "=" in item)
            if int(fields["removed"]) == 0 and int(fields["moved"]) == 0:
                break

        plan = request(address, "PLAN")
        # Header: OK PLAN versions_before=.. versions_retained=.. segments=N,
        # followed by one `id:physical:referenced:pinned:reclaimable:references:active`.
        entries = plan.split()[5:]
        pinned_total = 0
        for entry in entries:
            fields = entry.split(":")
            assert len(fields) == 7, entry
            pinned_total += int(fields[3])
        assert pinned_total > 0, f"follow lease should pin historical segments: {plan}"

        # Reconnect after the destructive maintenance: commit 1's original bytes
        # must still come back, in full, from the same token.
        line = request(address, f"FOLLOW NEXT {token}")
        sequence, changes = parse_commit(line)
        assert sequence == 1, line
        assert changes[0] == ("61", old_a_hex), "original overwritten value changed"
        assert changes[1] == ("62", old_b_hex), "original batch second write changed"

        # The live store has moved on; the stream did not jump to it.
        latest = request(address, "GET 61")
        assert latest == f"OK VALUE 6 {(bytes([6]) * 3000).hex()}", latest
        assert request(address, "GET 62") == "OK DELETED 3"

        # Acknowledge and release the lease; then let retention reclaim commit 1.
        assert request(address, f"FOLLOW ACK {token} 1") == f"OK FOLLOW ACK {token} 1"
        assert request(address, f"FOLLOW CLOSE {token}") == f"OK FOLLOW CLOSE {token}"
        assert request(address, "COMPACT").startswith("OK COMPACT ")
        for _ in range(12):
            answer = request(address, "CLEAN 256")
            fields = dict(item.split("=", 1) for item in answer.split()[2:] if "=" in item)
            if int(fields["removed"]) == 0:
                break
        assert not (store / "values" / "00000000000000000001.vlog").exists(), "old segment should be reclaimed"

        # Cursors past retention must be an explicit gap, never the latest.
        gap = request(address, "FOLLOW 0")
        assert gap.startswith("ERR gap "), gap
        assert "retention" in gap or "reclaimed" in gap, gap
        assert request(address, "FOLLOW 1").startswith("ERR gap "), request(address, "FOLLOW 1")
        assert request(address, "FOLLOW 6") == "OK FOLLOW UPTO_DATE 6 6"

        # The CLI surfaces the same gap with a nonzero exit.
        cli = subprocess.run(
            [binary, "follow", "--socket", address, "--from", "0", "--once"],
            capture_output=True, text=True, timeout=30,
        )
        assert cli.returncode != 0, cli.stdout
        assert "gap:" in cli.stderr, cli.stderr
    finally:
        stop_server(server)


def scenario_ordering_and_cli(binary, root):
    server, address, store = start_server(binary, root / "order", name="order.sock")
    try:
        assert request(address, "BATCH 3 61 6162 62 - 63 _") == "OK COMMIT 1"
        # commit 1 batch: key 61 = "ab", key 62 deleted, key 63 empty value.
        assert request(address, "PUT 64 7a") == "OK COMMIT 2"
        assert request(address, "DELETE 61") == "OK COMMIT 3"

        assert parse_commit(request(address, "FOLLOW 0")) == (
            1, [("61", "6162"), ("62", "-"), ("63", "_")]
        )
        assert parse_commit(request(address, "FOLLOW 1")) == (2, [("64", "7a")])
        assert parse_commit(request(address, "FOLLOW 2")) == (3, [("61", "-")])
        assert request(address, "FOLLOW 3") == "OK FOLLOW UPTO_DATE 3 3"

        # CLI one-shot consumer with a durable cursor file: each invocation
        # resumes exactly after the checkpoint and emits TSV event rows.
        cursor_file = root / "cursor.txt"
        cli = subprocess.run(
            [binary, "follow", "--socket", address, "--cursor", cursor_file, "--once"],
            capture_output=True, text=True, timeout=30,
        )
        assert cli.returncode == 0, cli.stderr
        assert cli.stdout.splitlines() == [
            "event\t1\tP\t61\t6162",
            "event\t1\tD\t62\t-",
            "event\t1\tP\t63\t",
        ], cli.stdout
        assert cursor_file.read_text().strip() == "1"

        cli = subprocess.run(
            [binary, "follow", "--socket", address, "--cursor", cursor_file, "--once"],
            capture_output=True, text=True, timeout=30,
        )
        assert cli.returncode == 0, cli.stderr
        assert cli.stdout.splitlines() == ["event\t2\tP\t64\t7a"], cli.stdout
        assert cursor_file.read_text().strip() == "2"

        # Wire format prints the raw protocol commit line.
        cli = subprocess.run(
            [binary, "follow", "--socket", address, "--cursor", cursor_file,
             "--once", "--format", "wire"],
            capture_output=True, text=True, timeout=30,
        )
        assert cli.returncode == 0, cli.stderr
        assert cli.stdout.strip() == "OK FOLLOW COMMIT 3 1 61 -", cli.stdout
        assert cursor_file.read_text().strip() == "3"

        # At the head, --once exits successfully with no event output.
        cli = subprocess.run(
            [binary, "follow", "--socket", address, "--cursor", cursor_file, "--once"],
            capture_output=True, text=True, timeout=30,
        )
        assert cli.returncode == 0, cli.stderr
        assert cli.stdout == "", cli.stdout

        # A continuous bounded run consumes two more commits written while it
        # is polling, then stops at --max-commits and checkpoints.
        for seq, key, value in [(4, "65", "6869"), (5, "66", "6a6b")]:
            assert request(address, f"PUT {key} {value}") == f"OK COMMIT {seq}"
        cli = subprocess.run(
            [binary, "follow", "--socket", address, "--cursor", cursor_file,
             "--max-commits", "2", "--poll-ms", "50"],
            capture_output=True, text=True, timeout=30,
        )
        assert cli.returncode == 0, cli.stderr
        assert cli.stdout.splitlines() == [
            "event\t4\tP\t65\t6869",
            "event\t5\tP\t66\t6a6b",
        ], cli.stdout
        assert cursor_file.read_text().strip() == "5"
    finally:
        stop_server(server)


def scenario_bare_cursor_pin(binary, root):
    """The simplest consumer: `FOLLOW <cursor>` over fresh connections only.

    The cursor argument itself is the checkpoint, so the server installs the
    implicit default follow pin; the first commit's bytes must survive churn
    and cleaning until the cursor advances past it.
    """
    server, address, _store = start_server(binary, root / "bare", name="bare.sock")
    try:
        old = bytes([0xCD]) * 2500
        old_hex = old.hex()
        assert request(address, f"BATCH 1 61 {old_hex}") == "OK COMMIT 1"

        sequence, changes = parse_commit(request(address, "FOLLOW 0"))
        assert (sequence, changes) == (1, [("61", old_hex)])

        for i in range(2, 6):
            assert request(address, f"PUT 61 {(bytes([i]) * 2500).hex()}") == f"OK COMMIT {i}"
        assert request(address, "COMPACT").startswith("OK COMPACT ")
        for _ in range(8):
            answer = request(address, "CLEAN 256")
            fields = dict(item.split("=", 1) for item in answer.split()[2:] if "=" in item)
            if int(fields["removed"]) == 0 and int(fields["moved"]) == 0:
                break

        # Reconnect with the same old cursor: the implicit pin held commit 1.
        sequence, changes = parse_commit(request(address, "FOLLOW 0"))
        assert (sequence, changes) == (1, [("61", old_hex)]), changes

        # Advance the checkpoint to 1 and let retention reclaim commit 1.
        assert parse_commit(request(address, "FOLLOW 1"))[0] == 2
        assert request(address, "COMPACT").startswith("OK COMPACT ")
        for _ in range(10):
            answer = request(address, "CLEAN 256")
            fields = dict(item.split("=", 1) for item in answer.split()[2:] if "=" in item)
            if int(fields["removed"]) == 0:
                break

        gap = request(address, "FOLLOW 0")
        assert gap.startswith("ERR gap "), gap
    finally:
        stop_server(server)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    with tempfile.TemporaryDirectory(prefix="ww-follow-") as temporary:
        root = Path(temporary)
        scenario_ordering_and_cli(binary, root)
        scenario_bare_cursor_pin(binary, root)
        scenario_pin_and_gap(binary, root)
    print("follow protocol, resume, pin-until-ack, gap reporting and CLI verified")


if __name__ == "__main__":
    main()
