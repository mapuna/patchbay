#!/usr/bin/env python3
# provision a disposable mix deployment and exercise separate containers for
# terminals, relays, the delivery endpoint, the origin, and three workers.
#
# Author: Anupam Gupta <mapuna@gmail.com>
# Copyright: Anupam Gupta <mapuna@gmail.com>

import argparse
import json
import os
import secrets
import socket
import statistics
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

from run_anonymous_demo import WORKERS, addresses, connections, inspect
from run_demo import Demo, certificates, wait_for
from run_private_demo import client

HERE = Path(__file__).resolve().parent
NAMES = ("gateway", "a", "b", "c")
DEVICES = 4
BULLETIN_BYTES = 8 + 16 * 4096 + 3309


def credentials(binary, openssl, root):
    """Write separate private directories and the relay-side public route map."""
    root.mkdir(mode=0o700)
    public = root / "public"
    public.mkdir(mode=0o755)
    for name in NAMES:
        secret = root / name
        secret.mkdir(mode=0o700)
        keys = [("ML-KEM-768", "kem", public / f"{name}.pem")]
        if name == "gateway":
            keys.append(("ML-DSA-65", "feed", public / "feed.pem"))
        for algorithm, filename, destination in keys:
            key = secret / f"{filename}.pem"
            subprocess.run(
                [openssl, "genpkey", "-algorithm", algorithm, "-out", key],
                check=True,
            )
            key.chmod(0o600)
            subprocess.run(
                [openssl, "pkey", "-in", key, "-pubout", "-out", destination],
                check=True,
            )
    routes = ["1 gateway mix-dropbox:9444 /keys/gateway.pem"]
    routes += [
        f"{number} relay-{name} mix-link-{name}:9443 /keys/{name}.pem"
        for number, name in enumerate(NAMES[1:], 2)
    ]
    (root / "internal.routes").write_text("\n".join(routes) + "\n")
    invites = root / "invites"
    subprocess.run(
        [binary / "chat", "--provision", "--gateway-roster", invites,
         str(DEVICES), "1,2,3", "2,4"],
        check=True,
    )
    aliases = (invites / "gateway.roster").read_text().splitlines()
    roster = root / "gateway" / "roster"
    with os.fdopen(os.open(roster, os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o600), "w") as gateway:
        for number, alias in enumerate(aliases, 1):
            directory = root / f"device{number}"
            directory.mkdir(mode=0o700)
            (invites / f"{number}.invite").rename(directory / "chat.invite")
            token = secrets.token_hex(32)
            with os.fdopen(os.open(directory / "token", os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o600), "w") as dest:
                dest.write(token + "\n")
            gateway.write(f"{alias} {token}\n")


def endpoint(address, port):
    return f"[{address}]:{port}" if ":" in str(address) else f"{address}:{port}"


def client_routes(path, destinations):
    lines = ["1 gateway - /keys/gateway.pem"]
    for number, (name, dest) in enumerate(zip(NAMES[1:], destinations, strict=True), 2):
        lines.append(f"{number} relay-{name} {dest} /keys/{name}.pem")
    path.write_text("\n".join(lines) + "\n")


def provision_demo(binary, root, mode, family):
    workers = root / "workers"
    workers.mkdir()
    certificates(workers, WORKERS)
    demo = Demo(binary, workers, mode, family)
    demo.project += "-mix-" + root.parent.name.rsplit("-", 1)[-1]
    demo.compose[demo.compose.index("-p") + 1] = demo.project
    demo.env.update(
        CHAT_MIX_KEYS=str(root / "mesh"),
        CHAT_ENTRY_PUBLISH_ADDRESS="[::1]" if family == "ipv6" else "127.0.0.1",
        CHAT_PRIVACY_IPV4="false" if family == "ipv6" else "true",
        CHAT_PRIVACY_IPV6="false" if family == "ipv4" else "true",
    )
    services = {
        f"device{number}": {
            "image": os.environ.get("CHAT_IMAGE", "ubuntu:24.04"),
            "user": f"{os.getuid()}:{os.getgid()}",
            "init": True,
            "read_only": True,
            "command": ["sleep", "infinity"],
            "environment": {"CHAT_PRIVACY_MODE": "mixnet"},
            "networks": ["client"],
            "volumes": [
                f"{binary}:/demo:ro",
                f"{root / 'mesh' / 'public'}:/keys:ro",
                f"{root / 'mesh' / f'device{number}'}:/device:rw",
            ],
        }
        for number in range(1, DEVICES + 1)
    }
    clients = root / "clients.json"
    clients.write_text(json.dumps({"services": services}))
    demo.compose.extend(("-f", str(HERE / "compose.mixnet.yaml"), "-f", str(clients)))
    return demo, list(services)


def read_bulletins(connection, count):
    with connection.makefile("rb") as stream:
        seen = set()
        for _ in range(count):
            bulletin = stream.read(BULLETIN_BYTES)
            assert len(bulletin) == BULLETIN_BYTES
            if bulletin[:8] != bytes(8):
                seen.add(bulletin)
        return seen


def check_public_feed(demo):
    with ExitStack() as stack:
        feeds = []
        for name in ("mix-a", "mix-b"):
            assign = demo.command("port", name, "9443").strip()
            host, port = assign.rsplit(":", 1)
            feeds.append(stack.enter_context(socket.create_connection((host.strip("[]"), int(port)), 3)))
        # both readers are online concurrently and receive the same signed snapshots.
        a = read_bulletins(feeds[0], 8)
        b = read_bulletins(feeds[1], 8)
        assert a & b, "public relays did not mirror the same signed feed"


def check_feed_failover(demo, relays):
    (_, old), = connections(demo, "device1")
    relay = next(name for name in relays if old[0] in addresses(demo, name, "client"))
    demo.command("pause", relay)
    try:
        wait_for(
            lambda: any(peer != old for _, peer in connections(demo, "device1")),
            "the terminal did not reconnect its bulletin stream to another relay",
        )
    finally:
        demo.command("unpause", relay)


def exercise(binary, openssl, root, mode, family):
    keys = root / "mesh"
    credentials(binary, openssl, keys)
    demo, devices = provision_demo(binary, root, mode, family)
    relays = ("mix-a", "mix-b", "mix-c")
    with demo, ExitStack() as stack:
        demo.command("up", "-d", "origin", *WORKERS, "mix-gateway", *relays, *devices)
        for service in ("origin", *WORKERS, "mix-gateway"):
            assert not inspect(demo, service, ".HostConfig.PortBindings"), service
        terminals = []
        public_ips = set()
        for number in range(1, DEVICES + 1):
            version = 6 if family == "ipv6" or (family == "dual" and number % 2 == 0) else 4
            relay_ips = [
                next(ip for ip in addresses(demo, name, "client") if ip.version == version)
                for name in relays
            ]
            public_ips.update(relay_ips)
            destinations = [endpoint(ip, 9443) for ip in relay_ips]
            client_routes(keys / f"device{number}" / "routes", destinations)
            terminals.append(stack.enter_context(client(demo, number, [
                "--anonymous", "/device/routes", ",".join(destinations),
                "/keys/feed.pem", "/device/token", "/device/chat.invite",
            ])))
        for terminal in terminals:
            terminal.expect("Private mix connected.")
        alice, bob, carol, dan = terminals
        durations = []
        began = time.monotonic()
        alice.send("First mixed private room.\n")
        bob.expect("Room 1 from device 1: First mixed private room.")
        carol.expect("Room 1 from device 1: First mixed private room.")
        durations.append(time.monotonic() - began)
        began = time.monotonic()
        carol.send("Concurrent room upload.\n")
        alice.send("Another concurrent upload.\n")
        bob.expect("Room 1 from device 3: Concurrent room upload.")
        bob.expect("Room 1 from device 1: Another concurrent upload.")
        durations.append(time.monotonic() - began)
        began = time.monotonic()
        bob.send("/dm 4\nMixed direct message.\n")
        dan.expect("Direct from device 2: Mixed direct message.")
        dan.send("/dm 2\nMixed direct reply.\n")
        bob.expect("Direct from device 4: Mixed direct reply.")
        durations.append(time.monotonic() - began)
        check_public_feed(demo)
        for device in devices:
            assert {peer for _, peer in connections(demo, device)} <= {
                (ip, 9443) for ip in public_ips
            }
        transit = set().union(*(addresses(demo, relay, "transit") for relay in relays))
        backend = list(connections(demo, "mix-gateway"))
        gateway_clients = {remote[0] for local, remote in backend if local[1] == 9444}
        assert gateway_clients and gateway_clients <= transit, gateway_clients
        dan.read(0.2)
        assert b"First mixed private room." not in dan.output
        assert b"Mixed direct message." not in alice.output + carol.output
        if mode == "peer" and family == "ipv4":
            check_feed_failover(demo, relays)
            carol.send("Room delivery after bulletin reconnect.\n")
            alice.expect("Room 1 from device 3: Room delivery after bulletin reconnect.")
        print(f"{mode} {family}: group, direct, shared bulletin and isolation passed; "
              f"median of three delivery checks {statistics.median(durations):.2f}s", flush=True)
        demo.command("stop", "-t", "0", "mix-gateway")
        for terminal in terminals:
            terminal.expect_disconnect("private mix disconnected")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--openssl", default="openssl")
    parser.add_argument("--prepare", type=Path)
    parser.add_argument("--mode", choices=("peer", "coordinator", "both"), default="peer")
    parser.add_argument("--family", choices=("ipv4", "ipv6", "dual", "all"), default="ipv4")
    options = parser.parse_args()
    binary = options.binary.resolve()
    if options.prepare:
        credentials(binary, options.openssl, options.prepare.resolve())
        return
    modes = ("peer", "coordinator") if options.mode == "both" else (options.mode,)
    families = ("ipv4", "ipv6", "dual") if options.family == "all" else (options.family,)
    for mode in modes:
        for family in families:
            with tempfile.TemporaryDirectory(prefix="patchbay-mix-demo-") as temporary:
                root = Path(temporary) / "demo"
                root.mkdir()
                exercise(binary, options.openssl, root, mode, family)


if __name__ == "__main__":
    main()
