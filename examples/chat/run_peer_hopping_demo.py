"""Provision and qualify randomized peer hopping on disposable networks.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
"""

import argparse
import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

from run_anonymous_demo import addresses, connections, inspect
from run_demo import Demo, certificates, wait_for
from run_private_demo import client

HERE = Path(__file__).resolve().parent
PEERS = ("alpha", "beta", "gamma", "delta")
NAME = "peer.chat.test"
DEVICES = 4


def peer_certificates(root, openssl):
    signer = root / "signer"
    signer.mkdir()
    workers = signer / "workers"
    workers.mkdir()
    certificates(workers, PEERS)

    def command(*arguments):
        return subprocess.check_output(
            [openssl, *arguments], cwd=signer, stderr=subprocess.PIPE
        )

    command(
        "req",
        "-x509",
        "-newkey",
        "ML-DSA-65",
        "-noenc",
        "-days",
        "2",
        "-subj",
        "/CN=Patchbay Peer Attachment CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE,pathlen:0",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout",
        "peer-ca.key",
        "-out",
        "peer-ca.crt",
    )
    (signer / "peer.ext").write_text(
        f"subjectAltName=DNS:{NAME}\n"
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n"
    )
    pins = {}
    for peer in PEERS:
        directory = root / peer
        directory.mkdir()
        worker = directory / "worker"
        worker.mkdir()
        for name in ("root.crt", f"{peer}.crt", f"{peer}.key"):
            shutil.copyfile(workers / name, worker / name)
        command(
            "req",
            "-new",
            "-newkey",
            "ML-DSA-65",
            "-noenc",
            "-subj",
            f"/CN={NAME}",
            "-keyout",
            directory / "peer.key",
            "-out",
            "peer.csr",
        )
        command(
            "x509",
            "-req",
            "-in",
            "peer.csr",
            "-CA",
            "peer-ca.crt",
            "-CAkey",
            "peer-ca.key",
            "-CAcreateserial",
            "-days",
            "2",
            "-extfile",
            "peer.ext",
            "-out",
            directory / "peer.crt",
        )
        pins[peer] = hashlib.sha256(
            command("x509", "-in", directory / "peer.crt", "-outform", "DER")
        ).hexdigest()
    shutil.copyfile(signer / "peer-ca.crt", root / "peer-ca.crt")
    (root / "entries.container").write_text(
        "".join(
            f"{entry}-entry:9443 {' '.join(pins[peer] for peer in PEERS if peer != entry)}\n"
            for entry in PEERS
        )
    )


def prepare(binary, openssl, root, epoch_seconds, epochs, grants_per_role):
    if epoch_seconds < 10 or epochs < 2 or grants_per_role < 2:
        raise ValueError(
            "use at least 10 seconds per epoch, 2 epochs, and 2 grants per role"
        )
    root.mkdir(mode=0o700)
    peer_certificates(root, openssl)
    invites = root / "invites"
    subprocess.run(
        [binary / "chat", "--provision", invites, str(DEVICES), "1,2,3", "2,4"],
        check=True,
    )
    for number in range(1, DEVICES + 1):
        device = root / f"device{number}"
        device.mkdir()
        (invites / f"{number}.invite").rename(device / "chat.invite")
        shutil.copyfile(root / "peer-ca.crt", device / "peer-ca.crt")
        shutil.copyfile(root / "entries.container", device / "entries")

    # per-epoch aliases and their order are independently sampled. the
    # shared book joins each grant only to its own routing epoch.
    starts = int(time.time())
    books = []
    routes = []
    wallets = [[] for _ in range(DEVICES)]
    for epoch in range(epochs):
        expires = starts + epoch_seconds
        window = f"{starts} {expires}"
        aliases = [secrets.token_hex(16) for _ in range(DEVICES)]
        routes.append((starts, expires, aliases))
        order = secrets.SystemRandom().sample(range(DEVICES), DEVICES)
        feeds = " ".join(aliases[index] for index in order)
        for index, wallet in enumerate(wallets):
            for role in ("p", "v"):
                for _ in range(grants_per_role):
                    grant = secrets.token_bytes(32)
                    digest = hashlib.sha256(grant).hexdigest()
                    alias = aliases[index] if role == "p" else "-"
                    books.append(
                        (digest, f"{window} {role} {digest} {alias} {feeds}\n")
                    )
                    wallet.append(
                        f"{window} {role} {grant.hex()} {' '.join(map(str, order))}\n"
                    )
        starts = expires
    (root / "grants.book").write_text("".join(line for _, line in sorted(books)))
    for number, wallet in enumerate(wallets, start=1):
        (root / f"device{number}" / "grants").write_text("".join(wallet))
    return routes


def deploy(binary, root, family, hop_seconds):
    demo = Demo(binary, root, "peer", family)
    demo.project = f"peer-hop-{family}-{root.parent.name.rsplit('-', 1)[-1]}"
    demo.compose = ["bash", str(HERE / "deploy_private_chat.sh"), "-p", demo.project]
    demo.env.update(
        CHAT_PRIVACY_MODE="peer-hopping",
        CHAT_PEER_CONFIG=str(root),
        CHAT_PRIVACY_IPV4="false" if family == "ipv6" else "true",
        CHAT_PRIVACY_IPV6="false" if family == "ipv4" else "true",
        CHAT_ENTRY_PUBLISH_ADDRESS="[::1]" if family != "ipv4" else "127.0.0.1",
    )
    services = {
        f"device{number}": {
            "image": os.environ.get("CHAT_IMAGE", "ubuntu:24.04"),
            "user": f"{os.getuid()}:{os.getgid()}",
            "init": True,
            "read_only": True,
            "command": ["sleep", "infinity"],
            "networks": ["client"],
            "environment": {
                "CHAT_PRIVACY_MODE": "peer-hopping",
                "CHAT_HOP_SECONDS": str(hop_seconds),
            },
            "volumes": [f"{binary}:/demo:ro", f"{root / f'device{number}'}:/device:rw"],
        }
        for number in range(1, DEVICES + 1)
    }
    override = root / "devices.json"
    override.write_text(json.dumps({"services": services}))
    demo.compose.extend(("-f", str(override)))
    return demo, list(services)


def owner(demo, alias, exclude=None):
    for peer in PEERS:
        if peer != exclude and re.search(
            rf"^OPEN {alias} ", demo.logs(peer), re.MULTILINE
        ):
            return peer


def attachments(demo):
    return {
        peer: sum(local[1] == 9444 for local, _ in connections(demo, peer))
        for peer in PEERS
    }


def peer_arguments():
    return [
        "--anonymous",
        "/device/entries",
        NAME,
        "/device/peer-ca.crt",
        "/device/grants",
        "/device/chat.invite",
    ]


def check_spending(demo, root):
    token = (root / "device1" / "grants").read_text().splitlines()[-1].split()[3]
    digest = hashlib.sha256(bytes.fromhex(token)).hexdigest()

    def spend(peer):
        return demo.command(
            "exec",
            "-T",
            peer,
            "bash",
            "-c",
            'exec 3<>/dev/tcp/$2-app/9110 && printf "SPEND\t%s\n" "$1" >&3 && cat <&3',
            "spend",
            digest,
            peer,
        ).strip()

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(spend, PEERS[:2])) == ["DENIED", "SPENT"]


def check_visibility(demo, devices):
    entry_names = [f"{peer}-entry" for peer in PEERS]
    public = set().union(*(addresses(demo, name, "client") for name in entry_names))
    transit = set().union(*(addresses(demo, name, "transit") for name in entry_names))
    for service in devices:
        sockets = list(connections(demo, service))
        assert len(sockets) == 2 and all(
            ip in public and port == 9443 for _, (ip, port) in sockets
        )
    for peer in PEERS:
        assert not inspect(demo, peer, ".HostConfig.PortBindings"), peer
        attachment_addresses = addresses(demo, peer, "transit")
        for local, remote in connections(demo, peer):
            if local[1] == 9444:
                assert local[0] in attachment_addresses and remote[0] in transit
    transit_probe = subprocess.run(
        [
            *demo.compose,
            "exec",
            "-T",
            "beta-entry",
            "timeout",
            "1",
            "bash",
            "-c",
            "true >/dev/tcp/alpha-attach/9110",
        ],
        env=demo.env,
        check=False,
        capture_output=True,
        timeout=4,
    )
    assert transit_probe.returncode != 0, (
        "the worker listener leaked onto the entry network"
    )


def wait_for_message(sender, receiver, line, display):
    def delivered():
        sender.send(line + "\n")
        receiver.read(0.4)
        return display.encode() in receiver.output

    wait_for(delivered, f"missing live delivery of {line}")


def exercise(binary, root, family, routes, hop_seconds, rollover, fault):
    demo, devices = deploy(binary, root, family, hop_seconds)
    with demo, ExitStack() as stack:
        demo.command("up", "-d", *PEERS, *(f"{p}-entry" for p in PEERS), *devices)

        def start(number):
            terminal = stack.enter_context(client(demo, number, peer_arguments()))
            terminal.expect("Publisher attached.")
            terminal.expect("Viewer attached.")
            return terminal

        alice, bob, carol, dan = [start(number) for number in range(1, DEVICES + 1)]
        wait_for_message(
            alice,
            bob,
            "First room message.",
            "Room 1 from device 1: First room message.",
        )
        wait_for_message(
            alice,
            carol,
            "First room message.",
            "Room 1 from device 1: First room message.",
        )
        bob.send("/dm 4\nMessage for Dan.\n")
        dan.expect("Direct from device 2: Message for Dan.")

        if hop_seconds or rollover:
            alice.expect("Publisher hopped.")
            alice.expect("Viewer hopped.")
            if rollover:
                wait_for(
                    lambda: any(
                        owner(demo, aliases[0]) for _, _, aliases in routes[1:]
                    ),
                    "publisher did not adopt a fresh epoch alias",
                )
            wait_for_message(
                alice,
                bob,
                "Room after scheduled hops.",
                "Room 1 from device 1: Room after scheduled hops.",
            )
            return

        check_visibility(demo, devices)
        check_spending(demo, root)

        aliases = next(
            aliases for start, end, aliases in routes if start <= time.time() < end
        )
        original = wait_for(
            lambda: owner(demo, aliases[0]), "alice's source owner did not open"
        )
        alice.send("/hop publisher\n")
        alice.expect("Publisher hopped.")
        changed = wait_for(
            lambda: owner(demo, aliases[0], exclude=original), "publisher did not hop"
        )
        assert changed != original
        assert f"CLOSED {aliases[0]} " in demo.logs(original)
        wait_for_message(
            alice,
            bob,
            "Room message after publisher hop.",
            "Room 1 from device 1: Room message after publisher hop.",
        )

        before = attachments(demo)
        bob.send("/hop viewer\n")
        bob.expect("Viewer hopped.")

        def worker_changed():
            now = attachments(demo)
            return sum(now.values()) == sum(before.values()) and now != before

        wait_for(worker_changed, "viewer attachment stayed on its original peer")
        wait_for_message(
            alice,
            bob,
            "Room message after viewer hop.",
            "Room 1 from device 1: Room message after viewer hop.",
        )
        dan.send("/dm 2\nPrivate reply after hopping.\n")
        bob.expect("Direct from device 4: Private reply after hopping.")

        for number, terminal in enumerate((alice, bob, carol, dan), start=1):
            terminal.read(0.2)
            assert all(
                token not in terminal.output
                for token in (b"alpha", b"beta", b"gamma", b"delta", b"TICKET")
            )
            assert all(
                remote[1] == 9443 for _, remote in connections(demo, f"device{number}")
            )
        assert b"First room message." not in dan.output

        if fault:
            target = next(
                peer
                for peer, count in attachments(demo).items()
                if count > before[peer]
            )
            if target == changed:
                before = attachments(demo)
                count = bob.output.count(b"Viewer hopped.")
                bob.send("/hop viewer\n")

                def moved():
                    bob.read(0.08)
                    return (
                        bob.output.count(b"Viewer hopped.") > count and worker_changed()
                    )

                wait_for(moved, "viewer did not move away from alice's publisher")
                target = next(
                    peer
                    for peer, count in attachments(demo).items()
                    if count > before[peer]
                )
                assert target != changed
            count = bob.output.count(b"Viewer hopped.")
            demo.command("stop", "-t", "0", target)

            def recovered():
                bob.read(0.08)
                return bob.output.count(b"Viewer hopped.") > count

            wait_for(recovered, "viewer did not recover after a peer stopped")
            wait_for_message(
                alice,
                bob,
                "Room after a peer stopped.",
                "Room 1 from device 1: Room after a peer stopped.",
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, required=True)
    parser.add_argument("--openssl", default="openssl")
    parser.add_argument("--prepare", type=Path)
    parser.add_argument("--epoch-seconds", type=int, default=600)
    parser.add_argument("--epochs", type=int, default=6)
    parser.add_argument("--grants-per-role", type=int, default=32)
    parser.add_argument("--hop-seconds", type=int, default=0)
    parser.add_argument("--verify-rollover", action="store_true")
    parser.add_argument("--fault", action="store_true")
    parser.add_argument(
        "--ip-family", choices=("ipv4", "ipv6", "dual"), action="append"
    )
    options = parser.parse_args()
    binary = options.bin.resolve()
    openssl = (
        str(Path(options.openssl).resolve())
        if "/" in options.openssl
        else options.openssl
    )
    os.umask(0o077)

    def provision(root):
        return prepare(
            binary,
            openssl,
            root,
            options.epoch_seconds,
            options.epochs,
            options.grants_per_role,
        )

    if options.prepare:
        provision(options.prepare.resolve())
        return
    for family in options.ip_family or ("ipv4",):
        with tempfile.TemporaryDirectory(prefix="patchbay-peer-hop-") as directory:
            root = Path(directory) / "deployment"
            routes = provision(root)
            exercise(
                binary,
                root,
                family,
                routes,
                options.hop_seconds,
                options.verify_rollover,
                options.fault,
            )
        print(f"peer hopping over {family} passed", flush=True)


if __name__ == "__main__":
    main()
