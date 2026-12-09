"""Qualify private rooms and direct messages on a disposable chat cluster.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
"""

import argparse
import json
import os
import re
import select
import subprocess
import tempfile
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

from run_demo import Demo, certificates, subscribe, wait_for


@contextmanager
def client(demo, device, arguments):
    command = [
        *demo.compose,
        "exec",
        "-T",
        f"device{device}",
        "/demo/chat",
        *arguments,
    ]
    with subprocess.Popen(
        command,
        env=demo.env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ) as child:

        class Client:
            def __init__(self):
                self.output = bytearray()
                self.exit_code = 0

            def send(self, text):
                child.stdin.write(text.encode())
                child.stdin.flush()

            def read(self, wait):
                deadline = time.monotonic() + wait
                while (remaining := deadline - time.monotonic()) > 0:
                    if not select.select([child.stdout], [], [], remaining)[0]:
                        return
                    data = os.read(child.stdout.fileno(), 4096)
                    if not data:
                        raise RuntimeError(self.output.decode(errors="replace"))
                    self.output.extend(data)

            def expect(self, text):
                def received():
                    self.read(0.08)
                    return text.encode() in self.output

                wait_for(received, f"device {device} did not display {text}")

            def expect_disconnect(self, message="private gateway disconnected"):
                self.exit_code = 1
                assert child.wait(timeout=15) == self.exit_code
                self.output.extend(child.stdout.read())
                assert message.encode() in self.output

        terminal = Client()
        try:
            yield terminal
            if terminal.exit_code == 0:
                terminal.send("/quit\n")
            assert child.wait(timeout=10) == terminal.exit_code
        finally:
            if child.poll() is None:
                child.kill()


def deploy(binary, root, mode, family):
    authority = root / "certs"
    authority.mkdir(mode=0o700)
    certificates(authority)
    invites = root / "invites"
    subprocess.run(
        [binary / "chat", "--provision", invites, "4", "1,2,3", "2,4"], check=True
    )
    source = (invites / "1.invite").read_bytes()[10:26].hex()
    services = {}
    for number in range(1, 5):
        directory = root / f"device{number}"
        directory.mkdir(mode=0o700)
        (invites / f"{number}.invite").rename(directory / f"{number}.invite")
        services[f"device{number}"] = {
            "image": os.environ.get("CHAT_IMAGE", "ubuntu:24.04"),
            "user": f"{os.getuid()}:{os.getgid()}",
            "init": True,
            "read_only": True,
            "command": ["sleep", "infinity"],
            "networks": ["application"],
            "volumes": [f"{binary}:/demo:ro", f"{directory}:/invite:rw"],
        }
    override = root / "private.json"
    override.write_text(json.dumps({"services": services}))
    demo = Demo(binary, authority, mode, family)
    demo.project = f"private-{mode}-{family}-{root.name.rsplit('-', 1)[-1]}"
    demo.compose[demo.compose.index("-p") + 1] = demo.project
    demo.compose.extend(("-f", str(override)))
    return demo, list(services), source


def exercise(binary, root, mode, family):
    demo, devices, source = deploy(binary, root, mode, family)
    with demo, ExitStack() as stack:
        demo.start("alpha", "beta", "gamma")
        demo.command("up", "-d", *devices)
        alice, bob, carol, dan = [
            stack.enter_context(
                client(
                    demo,
                    number,
                    [
                        "--private",
                        "origin:9100",
                        "beta:9110,alpha:9110",
                        f"/invite/{number}.invite",
                        publish,
                        view,
                    ],
                )
            )
            for number, (publish, view) in enumerate(
                (
                    ("alpha", "alpha"),
                    ("beta", "beta"),
                    ("gamma", "beta"),
                    ("beta", "gamma"),
                ),
                start=1,
            )
        ]
        for terminal in (alice, bob, carol, dan):
            terminal.expect("Viewing through ")
        observer = demo.viewer(stack, "slot-observer", 0, "beta")
        subscribe(observer, source, "remote")
        wait_for(
            lambda: f"RELAY {source} beta " in demo.logs("alpha"), "room relay missing"
        )
        idle = observer.expect("MESSAGE", source)[-1]
        assert re.fullmatch("[0-9a-f]{8192}", idle)
        alice.send("Only room one can read this.\n")
        bob.expect("Room 1 from device 1: Only room one can read this.")
        carol.expect("Room 1 from device 1: Only room one can read this.")
        assert re.fullmatch("[0-9a-f]{8192}", observer.expect("MESSAGE", source)[-1])
        bob.send("/dm 4\nPairwise secret from Bob.\n")
        dan.expect("Direct from device 2: Pairwise secret from Bob.")
        dan.send("/dm 2\nPairwise answer from Dan.\n")
        bob.expect("Direct from device 4: Pairwise answer from Dan.")
        for terminal, secret in (
            (dan, b"Only room one"),
            (alice, b"Pairwise secret"),
            (carol, b"Pairwise answer"),
        ):
            terminal.read(0.4)
            assert secret not in terminal.output

        demo.disconnect("application", "gamma")

        def reconnected():
            dan.read(0.08)
            return any(
                f"Viewing through {worker}".encode() in dan.output
                for worker in ("alpha", "beta")
            )

        wait_for(reconnected, "device 4 did not reconnect to a different viewer worker")
        bob.send("/room 2\nRoom two after reconnect.\n")
        dan.expect("Room 2 from device 2: Room two after reconnect.")
        for name in ("origin", "alpha", "beta", "gamma"):
            log = demo.logs(name)
            assert "Only room one" not in log and "Pairwise secret" not in log


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, required=True)
    parser.add_argument(
        "--ip-family", choices=("ipv4", "ipv6", "dual"), action="append"
    )
    parser.add_argument("--mode", choices=("coordinator", "peer"), action="append")
    options = parser.parse_args()
    for family in options.ip_family or ("ipv4",):
        for mode in options.mode or ("coordinator", "peer"):
            with tempfile.TemporaryDirectory(prefix="patchbay-private-") as directory:
                exercise(options.bin.resolve(), Path(directory), mode, family)
            print(f"{mode} private chat over {family} passed", flush=True)


if __name__ == "__main__":
    main()
