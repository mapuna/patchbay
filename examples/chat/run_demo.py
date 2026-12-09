"""Exercise the installed-library chat example with disposable Compose nodes.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
"""

import argparse
import os
import secrets
import select
import socket
import subprocess
import tempfile
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

HERE = Path(__file__).resolve().parent
WAIT = 20


def certificates(directory, names=("solo", "alpha", "beta", "gamma")):
    """Issue local test certificates for the worker DNS names."""

    def openssl(*args):
        subprocess.run(
            ["openssl", *args], cwd=directory, check=True, capture_output=True
        )

    openssl(
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=Patchbay chat demo",
        "-keyout",
        "root.key",
        "-out",
        "root.crt",
    )
    for name in names:
        extensions = directory / f"{name}.ext"
        extensions.write_text(
            f"subjectAltName=DNS:{name}-raft\nextendedKeyUsage=serverAuth,clientAuth\n"
        )
        openssl(
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            f"/CN={name}",
            "-keyout",
            f"{name}.key",
            "-out",
            f"{name}.csr",
        )
        openssl(
            "x509",
            "-req",
            "-in",
            f"{name}.csr",
            "-CA",
            "root.crt",
            "-CAkey",
            "root.key",
            "-CAcreateserial",
            "-days",
            "1",
            "-extfile",
            extensions.name,
            "-out",
            f"{name}.crt",
        )


def wait_for(check, message):
    deadline = time.monotonic() + WAIT
    while time.monotonic() < deadline:
        try:
            if result := check():
                return result
        except (ConnectionError, TimeoutError, OSError):
            pass
        time.sleep(0.12)
    raise RuntimeError(message)


class Wire:
    def __init__(self, endpoint):
        self.socket = socket.create_connection(endpoint, timeout=2)
        self.pending = bytearray()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.socket.close()

    def send(self, *fields):
        self.socket.sendall(("\t".join(fields) + "\n").encode())

    def frame(self, timeout=2):
        deadline = time.monotonic() + timeout
        while b"\n" not in self.pending:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            self.socket.settimeout(remaining)
            received = self.socket.recv(4096)
            if not received:
                raise ConnectionError("peer closed")
            self.pending.extend(received)
        line, _, rest = self.pending.partition(b"\n")
        self.pending = rest
        return line.decode().split("\t")

    def expect(self, *fields):
        deadline = time.monotonic() + WAIT
        while frame := self.frame(max(0, deadline - time.monotonic())):
            if frame[: len(fields)] == list(fields):
                return frame

    def skip_message(self, name, text):
        deadline = time.monotonic() + 0.8
        try:
            while time.monotonic() < deadline:
                assert self.frame(deadline - time.monotonic()) != [
                    "MESSAGE",
                    name,
                    text,
                ]
        except TimeoutError:
            return


class Demo:
    def __init__(self, binary, directory, mode, ip_family):
        self.project = f"chat-{mode}-{ip_family}-{directory.name.rsplit('-', 1)[-1]}"
        self.compose = [
            "docker",
            "compose",
            "-f",
            str(HERE / "compose.yaml"),
            "-p",
            self.project,
        ]
        if ip_family == "ipv6":
            self.compose.extend(("-f", str(HERE / "compose.ipv6.yaml")))
        if mode == "solo":
            self.compose.extend(("--profile", "solo"))
        self.env = os.environ | {
            "CHAT_BIN": str(binary),
            "CHAT_CERTS": str(directory),
            "CHAT_UID": f"{os.getuid()}:{os.getgid()}",
            "CHAT_MODE": "coordinator" if mode == "solo" else mode,
            "CHAT_IPV6": "true" if ip_family == "dual" else "false",
            "CHAT_PUBLISH_ADDRESS": "[::1]" if ip_family == "ipv6" else "127.0.0.1",
            # exercise both host address families in the dual-stack run.
            "CHAT_ORIGIN_PUBLISH_ADDRESS": "127.0.0.1" if ip_family == "ipv4" else "[::1]",
        }
        self.endpoints = {}

    def command(self, *command):
        return subprocess.check_output(
            [*self.compose, *command], env=self.env, text=True
        )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, *_):
        try:
            if exc_type:
                print(self.command("logs", "--no-color"))
        finally:
            self.command("down", "-v")

    def start(self, *nodes):
        self.command("up", "-d", "origin", *nodes)
        for name in ("origin", *nodes):
            port = 9100 if name == "origin" else 9110
            assigned = self.command("port", name, str(port)).strip()
            host, port = assigned.rsplit(":", 1)
            self.endpoints[name] = (host.strip("[]"), int(port))
        for name in nodes:
            wait_for(
                lambda name=name: self.request(name, "PING")[0] == "READY",
                f"{name} did not become ready",
            )

    def request(self, name, *command):
        with Wire(self.endpoints[name]) as wire:
            wire.send(*command)
            return wire.frame()

    def disconnect(self, network, node):
        identifier = self.command("ps", "-q", node).strip()
        subprocess.run(
            [
                "docker",
                "network",
                "disconnect",
                f"{self.project}_{network}",
                identifier,
            ],
            check=True,
        )

    def logs(self, node):
        return self.command("logs", "--no-color", "--no-log-prefix", node)

    def publisher(self, stack, name, worker):
        publisher = stack.enter_context(Wire(self.endpoints["origin"]))
        publisher.send("PUBLISH", name)
        publisher.expect("PUBLISHING", name)
        wait_for(
            lambda: (
                self.request("beta", "REGISTER", name, worker)
                == ["OWNER", name, worker]
            ),
            f"could not place {name}",
        )
        return publisher

    def viewer(self, stack, name, generation, worker):
        def ticket():
            reply = self.request("beta", "ADMIT", name, str(generation), worker)
            return reply if reply[0] == "TICKET" else None

        offer = wait_for(ticket, f"could not admit {name} through {worker}")
        destination = offer[1].rsplit(":", 1)[0]
        assert destination == worker
        viewer = stack.enter_context(Wire(self.endpoints[destination]))
        viewer.send("BIND", *offer[2:])
        viewer.expect("BOUND", worker)
        return viewer


@contextmanager
def terminal(demo, ingress, user, *placement):
    command = [
        *demo.compose,
        "exec",
        "-T",
        "origin",
        "/demo/chat",
        "origin:9100",
        ingress,
        user,
        *placement,
    ]
    with subprocess.Popen(
        command,
        env=demo.env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ) as client:
        pending = bytearray()

        def await_text(*patterns):
            deadline = time.monotonic() + WAIT
            while time.monotonic() < deadline:
                for pattern in patterns:
                    if (start := pending.find(pattern)) >= 0:
                        del pending[: start + len(pattern)]
                        return pattern
                if select.select([client.stdout], [], [], 0.2)[0]:
                    if not (output := os.read(client.stdout.fileno(), 4096)):
                        break
                    pending.extend(output)
            raise RuntimeError(pending.decode(errors="replace"))

        def send(text):
            client.stdin.write(text)
            client.stdin.flush()

        try:
            yield send, await_text
            send(b"/quit\n")
            assert client.wait(timeout=WAIT) == 0
        finally:
            if client.poll() is None:
                client.kill()


def terminal_demo(demo):
    demo.start("solo")
    with terminal(demo, "solo:9110", "terminal-user") as (send, await_text):
        await_text(b"Viewing through solo")
        send(b"/sub terminal-user\n")
        await_text(b"[ROUTE terminal-user local")
        send(b"hello from the terminal\n")
        await_text(b"terminal-user: hello from the terminal")


def subscribe(viewer, source, location):
    viewer.send("SUB", source)
    viewer.expect("SUBSCRIBED", source)
    return viewer.expect("ROUTE", source, location)


def opaque_slot_demo(demo):
    """Check the relay's ability to forward bounded opaque slots to a group."""
    owners = ("alpha", "beta", "gamma")
    viewer_workers = ("alpha", "beta", "beta")
    sources = [secrets.token_hex(16) for _ in owners]
    with ExitStack() as stack:
        publishers = [
            demo.publisher(stack, source, owner)
            for source, owner in zip(sources, owners, strict=True)
        ]
        viewers = [
            demo.viewer(stack, secrets.token_hex(16), 0, worker)
            for worker in viewer_workers
        ]
        for viewer, worker in zip(viewers, viewer_workers, strict=True):
            for source, owner in zip(sources, owners, strict=True):
                subscribe(viewer, source, "local" if worker == owner else "remote")
        for source, owner in zip(sources, owners, strict=True):
            for worker in sorted(set(viewer_workers) - {owner}):
                relay = f"RELAY {source} {worker} "
                wait_for(
                    lambda owner=owner, relay=relay: relay in demo.logs(owner),
                    f"missing {relay}",
                )

        for source, publisher in zip(sources, publishers, strict=True):
            # test the chat's full 1000-byte payload as opaque data.
            slot = secrets.token_hex(500)
            publisher.send("MSG", slot)
            for viewer in viewers:
                assert viewer.expect("MESSAGE", source) == ["MESSAGE", source, slot]
        assert demo.logs("alpha").count(f"RELAY {sources[0]} beta ") == 1


def cluster_demo(demo):
    demo.start("alpha", "beta", "gamma")
    opaque_slot_demo(demo)
    with ExitStack() as stack:
        alice = demo.publisher(stack, "Alice", "alpha")
        bob = demo.publisher(stack, "Bob", "beta")
        demo.publisher(stack, "Carol", "gamma")
        alice_view = demo.viewer(stack, "alice-view", 1, "beta")
        bob_view = demo.viewer(stack, "bob-view", 1, "gamma")
        carol_view = demo.viewer(stack, "carol-view", 1, "gamma")
        subscribe(alice_view, "Bob", "local")
        old_stream = subscribe(bob_view, "Alice", "remote")[-1]
        subscribe(carol_view, "Alice", "remote")
        wait_for(
            lambda: f"RELAY Alice gamma {old_stream}" in demo.logs("alpha"),
            "the shared relay never reached the source owner",
        )
        bob.send("MSG", "local Bob")
        alice_view.expect("MESSAGE", "Bob", "local Bob")
        alice.send("MSG", "shared Alice")
        bob_view.expect("MESSAGE", "Alice", "shared Alice")
        carol_view.expect("MESSAGE", "Alice", "shared Alice")
        assert demo.logs("alpha").count(f"RELAY Alice gamma {old_stream}") == 1

        assert demo.request("gamma", "BLOCK", "bob-view", "Alice") == [
            "BLOCKED",
            "bob-view",
            "Alice",
        ]
        bob_view.expect("REVOKED", "Alice")
        bob_view.send("SUB", "Alice")
        bob_view.expect("ERROR", "source is blocked for this viewer")
        alice.send("MSG", "Carol only")
        carol_view.expect("MESSAGE", "Alice", "Carol only")
        bob_view.skip_message("Alice", "Carol only")

        send, await_text = stack.enter_context(
            terminal(demo, "beta:9110,alpha:9110", "terminal-user", "beta", "gamma")
        )
        await_text(b"Viewing through gamma")
        send(b"/sub Alice\n")
        await_text(b"[ROUTE Alice remote")
        demo.disconnect("application", "gamma")
        carol_view = demo.viewer(stack, "carol-view", 2, "beta")
        assert subscribe(carol_view, "Alice", "remote")[-1] == old_stream
        wait_for(
            lambda: f"RELAY Alice beta {old_stream}" in demo.logs("alpha"),
            "the reconnect did not attach to the source",
        )
        await_text(b"Viewing through alpha", b"Viewing through beta")
        await_text(b"[ROUTE Alice local", b"[ROUTE Alice remote")
        alice.send("MSG", "after a viewer reconnect")
        carol_view.expect("MESSAGE", "Alice", "after a viewer reconnect")
        await_text(b"Alice: after a viewer reconnect")
        assert demo.logs("origin").count("OPEN Alice ") == 1

        demo.disconnect("authority", "alpha")
        wait_for(
            lambda: demo.request("beta", "RETIRE", "Alice") == ["RETIRING", "Alice"],
            "the surviving authority did not accept retirement",
        )
        carol_view.expect("ROUTE", "Alice", "unavailable")
        assert demo.logs("origin").count("OPEN Alice ") == 1
        assert f"CLOSED Alice {old_stream}" not in demo.logs("origin")
        wait_for(
            lambda: (
                demo.request("beta", "MOVE", "Alice", "beta")
                == ["OWNER", "Alice", "beta"]
            ),
            "the source did not move after retirement",
        )
        final_route = carol_view.expect("ROUTE", "Alice", "local")
        assert final_route[-1] != old_stream
        alice.send("MSG", "new stream")
        carol_view.expect("MESSAGE", "Alice", "new stream")
        origin = demo.logs("origin")
        assert origin.index(f"CLOSED Alice {old_stream}") < origin.index(
            f"OPEN Alice {final_route[-1]}"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path)
    parser.add_argument(
        "--certs", type=Path, help="generate demo credentials in a new directory"
    )
    parser.add_argument(
        "--mode", choices=("solo", "coordinator", "peer"), action="append"
    )
    parser.add_argument(
        "--ip-family", choices=("ipv4", "ipv6", "dual"), action="append",
        help="test one or more network configurations (default: ipv4)",
    )
    options = parser.parse_args()
    if options.certs is not None:
        options.certs.mkdir(mode=0o700)
        certificates(options.certs)
        return
    if options.bin is None:
        parser.error("use --bin for the tests or --certs for credentials")
    binary = options.bin.resolve()
    if not all(
        os.access(binary / name, os.X_OK)
        for name in ("chat-origin", "chat-node", "chat")
    ):
        parser.error("--bin must contain the three built chat executables")
    for ip_family in options.ip_family or ("ipv4",):
        for mode in options.mode or ("solo", "coordinator", "peer"):
            with tempfile.TemporaryDirectory(prefix="chat-certs-") as directory:
                certificates(Path(directory))
                with Demo(binary, Path(directory), mode, ip_family) as demo:
                    (terminal_demo if mode == "solo" else cluster_demo)(demo)
            print(f"{mode} chat over {ip_family} passed", flush=True)


if __name__ == "__main__":
    main()
