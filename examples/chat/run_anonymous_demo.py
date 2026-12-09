"""Provision and qualify the split entry and gateway on isolated networks.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
"""

import argparse
import hashlib
import ipaddress
import json
import os
import select
import socket
import struct
import subprocess
import tempfile
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

from run_demo import Demo, certificates, wait_for
from run_private_demo import client

HERE = Path(__file__).resolve().parent
WORKERS = ("alpha", "beta", "gamma")
NAME = "gateway.chat.test"
SLOT_BYTES = 4096
DEVICES = 4
TLS_POLICY = (
    "-tls1_3",
    "-groups",
    "MLKEM768",
    "-sigalgs",
    "mldsa65",
    "-alpn",
    "pbchat-gateway/1",
)


def prepare(binary, openssl, root):
    root.mkdir(mode=0o700)
    signer = root / "signer"
    gateway = root / "gateway"
    (gateway / "devices").mkdir(mode=0o700, parents=True)
    signer.mkdir(mode=0o700)
    authority = root / "workers"
    authority.mkdir(mode=0o700)
    certificates(authority)

    def command(*arguments):
        subprocess.run(
            [openssl, *arguments], check=True, cwd=signer, stdout=subprocess.DEVNULL
        )

    def ca(name):
        command(
            "req",
            "-x509",
            "-newkey",
            "ML-DSA-65",
            "-noenc",
            "-days",
            "2",
            "-subj",
            f"/CN=Patchbay Chat {name} CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE,pathlen:0",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout",
            f"{name}-ca.key",
            "-out",
            f"{name}-ca.crt",
        )

    def issue(directory, leaf, name, purpose, authority):
        extensions = signer / "leaf.ext"
        extensions.write_text(
            "basicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature\n"
            f"extendedKeyUsage={purpose}\nsubjectAltName=DNS:{name}\n"
        )
        request = signer / "leaf.csr"
        command(
            "req",
            "-new",
            "-newkey",
            "ML-DSA-65",
            "-noenc",
            "-subj",
            f"/CN={name}",
            "-keyout",
            directory / f"{leaf}.key",
            "-out",
            request,
        )
        command(
            "x509",
            "-req",
            "-in",
            request,
            "-CA",
            f"{authority}-ca.crt",
            "-CAkey",
            f"{authority}-ca.key",
            "-CAcreateserial",
            "-days",
            "2",
            "-extfile",
            extensions,
            "-out",
            directory / f"{leaf}.crt",
        )

    ca("entry-gateway")
    ca("device")
    issue(gateway, "gateway", NAME, "serverAuth", "entry-gateway")
    (gateway / "device-ca.crt").write_bytes((signer / "device-ca.crt").read_bytes())
    invites = root / "invites"
    subprocess.run(
        [
            binary / "chat",
            "--provision",
            "--gateway-roster",
            invites,
            str(DEVICES),
            "1,2,3",
            "2,4",
        ],
        check=True,
    )
    (invites / "gateway.roster").rename(gateway / "gateway.roster")
    for number in range(1, DEVICES + 1):
        directory = root / f"device{number}"
        directory.mkdir(mode=0o700)
        (invites / f"{number}.invite").rename(directory / "chat.invite")
        issue(directory, "device", f"device{number}.chat.test", "clientAuth", "device")
        (directory / "gateway-ca.crt").write_bytes(
            (signer / "entry-gateway-ca.crt").read_bytes()
        )
        (gateway / "devices" / f"{number}.crt").write_bytes(
            (directory / "device.crt").read_bytes()
        )
    # an authority-signed device with no enrolled publisher alias.
    issue(signer, "extra", "unlisted.chat.test", "clientAuth", "device")


def deploy(binary, root, mode, family):
    demo = Demo(binary, root / "workers", mode, family)
    demo.project = f"anonymous-{mode}-{family}-{root.parent.name.rsplit('-', 1)[-1]}"
    demo.compose[demo.compose.index("-p") + 1] = demo.project
    demo.env.update(
        CHAT_GATEWAY=str(root / "gateway"),
        CHAT_ENTRY_PUBLISH_ADDRESS="[::1]" if family != "ipv4" else "127.0.0.1",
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
            "networks": ["client"],
            "volumes": [f"{binary}:/demo:ro", f"{root / f'device{number}'}:/device:rw"],
        }
        for number in range(1, DEVICES + 1)
    }
    override = root / "clients.json"
    override.write_text(json.dumps({"services": services}))
    demo.compose.extend(("-f", str(HERE / "compose.privacy.yaml"), "-f", str(override)))
    return demo, list(services)


def inspect(demo, service, field):
    identifier = demo.command("ps", "-q", service).strip()
    result = subprocess.check_output(
        ["docker", "inspect", "--format", "{{json " + field + "}}", identifier],
        text=True,
    )
    return json.loads(result)


def addresses(demo, service, network):
    networks = inspect(demo, service, ".NetworkSettings.Networks")
    record = networks[f"{demo.project}_{network}"]
    return {
        ipaddress.ip_address(record[key])
        for key in ("IPAddress", "GlobalIPv6Address")
        if record[key]
    }


def parse_endpoint(endpoint):
    raw, port = endpoint.split(":")
    address = ipaddress.ip_address(
        b"".join(
            struct.pack("=I", int(raw[offset : offset + 8], 16))
            for offset in range(0, len(raw), 8)
        )
    )
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    return address, int(port, 16)


def connections(demo, service):
    tables = demo.command(
        "exec", "-T", service, "cat", "/proc/net/tcp", "/proc/net/tcp6"
    )
    for line in tables.splitlines():
        fields = line.split()
        if len(fields) > 3 and fields[3] == "01":
            yield parse_endpoint(fields[1]), parse_endpoint(fields[2])


def assert_networks(demo, devices):
    entry = addresses(demo, "entry", "client")
    gateway_app = addresses(demo, "gateway", "application")
    gateway_transit = addresses(demo, "gateway", "transit")
    entry_transit = addresses(demo, "entry", "transit")
    for service in ("origin", *WORKERS, "gateway"):
        assert not inspect(demo, service, ".HostConfig.PortBindings"), service
    for service in devices:
        peers = {peer for _, peer in connections(demo, service)}
        assert len(peers) == 1 and all(
            ip in entry and port == 9443 for ip, port in peers
        ), peers
    seen = list(connections(demo, "gateway"))
    terminal_peers = {incoming[0] for local, incoming in seen if local[1] == 9444}
    assert terminal_peers and terminal_peers <= entry_transit, terminal_peers
    assert all(local[0] in gateway_transit for local, _ in seen if local[1] == 9444)
    origin = list(connections(demo, "origin"))
    assert sum(
        local[1] == 9100 and peer[0] in gateway_app for local, peer in origin
    ) == len(devices)
    viewer_count = 0
    for worker in WORKERS:
        if not inspect(demo, worker, ".NetworkSettings.Networks").get(
            f"{demo.project}_application"
        ):
            continue
        peers = [
            peer[0] for local, peer in connections(demo, worker) if local[1] == 9110
        ]
        assert set(peers) <= gateway_app, (worker, peers)
        viewer_count += len(peers)
    return viewer_count


def verify_isolation(demo, family):
    addresses_to_check = addresses(demo, "alpha", "application")
    for address in addresses_to_check:
        probe = subprocess.run(
            [
                *demo.compose,
                "exec",
                "-T",
                "device1",
                "timeout",
                "1",
                "bash",
                "-c",
                'true >"/dev/tcp/$1/9110"',
                "direct",
                str(address),
            ],
            check=False,
            capture_output=True,
            env=demo.env,
            timeout=4,
        )
        assert probe.returncode != 0, (
            family,
            address,
            "direct worker socket was reachable",
        )


def terminal_arguments(gateway=NAME, entry="entry:9443"):
    return [
        "--anonymous",
        entry,
        gateway,
        "/device/gateway-ca.crt",
        "/device/device.crt",
        "/device/device.key",
        "/device/chat.invite",
    ]


def ready(endpoint):
    with socket.create_connection(endpoint, timeout=0.5):
        return True


def viewer_worker(demo):
    gateway = addresses(demo, "gateway", "application")
    for worker in WORKERS:
        if any(
            local[1] == 9110 and peer[0] in gateway
            for local, peer in connections(demo, worker)
        ):
            return worker


def publisher_owner(demo, alias):
    reply = (
        demo.command(
            "exec",
            "-T",
            "gateway",
            "bash",
            "-c",
            'exec 3<>/dev/tcp/alpha/9110 && printf "REGISTER\t%s\n" "$1" >&3 && IFS= read -r -t 2 reply <&3 && printf "%s\n" "$reply"',
            "register",
            alias,
        )
        .rstrip("\n")
        .split("\t")
    )
    assert reply[:2] == ["OWNER", alias], reply
    return reply[2]


def read_bytes(child, count, timeout=4):
    deadline = time.monotonic() + timeout
    result = bytearray()
    while len(result) < count:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([child.stdout], [], [], remaining)[0]:
            raise TimeoutError("gateway did not finish its TLS record")
        block = os.read(child.stdout.fileno(), count - len(result))
        if not block:
            break
        result.extend(block)
    return bytes(result)


@contextmanager
def wire(openssl, endpoint, ca, cert, key):
    host, port = endpoint
    address = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
    with subprocess.Popen(
        [
            openssl,
            "s_client",
            "-connect",
            address,
            "-servername",
            NAME,
            "-verify_hostname",
            NAME,
            "-verify_return_error",
            "-CAfile",
            ca,
            "-cert",
            cert,
            "-key",
            key,
            "-quiet",
            "-ign_eof",
            *TLS_POLICY,
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()


def write_wire(child, content):
    child.stdin.write(content)
    child.stdin.flush()


def check_wire(openssl, endpoint, root):
    device = root / "device1"
    aliases = (root / "gateway" / "gateway.roster").read_bytes().splitlines()
    proof = hashlib.sha256(aliases[0] + b"".join(aliases)).digest()
    ca = device / "gateway-ca.crt"
    with wire(
        openssl,
        endpoint,
        ca,
        root / "signer" / "extra.crt",
        root / "signer" / "extra.key",
    ) as probe:
        assert read_bytes(probe, 1) == b"", "unlisted device was admitted"
    with wire(
        openssl, endpoint, ca, device / "device.crt", device / "device.key"
    ) as probe:
        write_wire(probe, bytes(len(proof)))
        assert read_bytes(probe, 1) == b"", "wrong delivery group was admitted"
    with wire(
        openssl, endpoint, ca, device / "device.crt", device / "device.key"
    ) as probe:
        write_wire(probe, proof[:4])
        write_wire(probe, proof[4:])
        assert read_bytes(probe, 1, timeout=18) == b"\x01", (
            "gateway rejected enrollment"
        )
        for _ in range(2):
            write_wire(probe, bytes(19))
            write_wire(probe, bytes(SLOT_BYTES - 19))
            bundle = read_bytes(probe, DEVICES * SLOT_BYTES)
            assert len(bundle) == DEVICES * SLOT_BYTES
            for token in (b"TICKET\t", b"OWNER\t", b"ROUTE\t", b"BOUND\t", b":9110"):
                assert token not in bundle
        write_wire(probe, bytes(19))
        assert read_bytes(probe, 1) == b"", "gateway accepted a truncated cell"


def exercise(binary, openssl, root, mode, family):
    demo, devices = deploy(binary, root, mode, family)
    with demo, ExitStack() as stack:
        demo.command("up", "-d", "origin", *WORKERS, "entry", "gateway", *devices)
        assigned = demo.command("port", "entry", "9443").strip()
        host, port = assigned.rsplit(":", 1)
        endpoint = (host.strip("[]"), int(port))
        wait_for(lambda: ready(endpoint), "entry did not become ready")
        if mode == "coordinator":
            verify_isolation(demo, family)
        if mode == "coordinator" and family == "ipv4":
            verify = subprocess.run(
                [
                    *demo.compose,
                    "exec",
                    "-T",
                    "device1",
                    "/demo/chat",
                    *terminal_arguments("wrong.chat.test"),
                ],
                check=False,
                capture_output=True,
                env=demo.env,
                timeout=8,
            )
            assert (
                verify.returncode == 1
                and b"could not authenticate private gateway" in verify.stderr
            )
            check_wire(openssl, endpoint, root)

        def start(number):
            entry = "entry:9443"
            if family == "dual":
                wanted = 4 if number % 2 else 6
                public = next(
                    ip
                    for ip in addresses(demo, "entry", "client")
                    if ip.version == wanted
                )
                entry = f"{public}:9443" if wanted == 4 else f"[{public}]:9443"
            terminal = stack.enter_context(
                client(demo, number, terminal_arguments(entry=entry))
            )
            terminal.expect("Private gateway connected.")
            return terminal

        alice = start(1)
        first = wait_for(lambda: viewer_worker(demo), "initial viewer did not bind")
        bob, carol, dan = (start(number) for number in range(2, DEVICES + 1))
        alice.send("First private room.\n")
        bob.expect("Room 1 from device 1: First private room.")
        carol.expect("Room 1 from device 1: First private room.")
        carol.send("Carol's simultaneous room feed.\n")
        alice.send("Alice's simultaneous room feed.\n")
        bob.expect("Room 1 from device 3: Carol's simultaneous room feed.")
        bob.expect("Room 1 from device 1: Alice's simultaneous room feed.")
        bob.send("/dm 4\nPrivate message to Dan.\n")
        dan.expect("Direct from device 2: Private message to Dan.")
        dan.send("/dm 2\nPrivate reply to Bob.\n")
        bob.expect("Direct from device 4: Private reply to Bob.")
        assert assert_networks(demo, devices) >= DEVICES

        aliases = (root / "gateway" / "gateway.roster").read_text().splitlines()
        # keep the chosen publisher's worker reachable when isolating alice's viewer.
        survivor = next(
            number
            for number in (2, 3, 4)
            if publisher_owner(demo, aliases[number - 1]) != first
        )
        sender = (alice, bob, carol, dan)[survivor - 1]
        demo.disconnect("application", first)
        wait_for(
            lambda: assert_networks(demo, devices) >= DEVICES, "viewers did not recover"
        )
        sender.send("/dm 1\nDirect message after failover.\n")
        alice.expect(f"Direct from device {survivor}: Direct message after failover.")
        room = 1 if survivor in (2, 3) else 2
        sender.send(f"/room {room}\nRoom message after failover.\n")
        receiver = alice if room == 1 else bob
        receiver.expect(
            f"Room {room} from device {survivor}: Room message after failover."
        )

        for terminal in (alice, bob, carol, dan):
            terminal.read(0.2)
            for token in (
                b"Viewing through",
                b"Publishing as",
                b"TICKET",
                b":9110",
                b"alpha",
                b"beta",
                b"gamma",
            ):
                assert token not in terminal.output
        assert b"First private room." not in dan.output
        assert b"Private message to Dan." not in alice.output + carol.output
        demo.command("stop", "-t", "0", "gateway")
        for terminal in (alice, bob, carol, dan):
            terminal.expect_disconnect()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, required=True)
    parser.add_argument("--openssl", default="openssl")
    parser.add_argument("--prepare", type=Path)
    parser.add_argument(
        "--ip-family", choices=("ipv4", "ipv6", "dual"), action="append"
    )
    parser.add_argument("--mode", choices=("coordinator", "peer"), action="append")
    options = parser.parse_args()
    binary = options.bin.resolve()
    openssl = (
        str(Path(options.openssl).resolve())
        if "/" in options.openssl
        else options.openssl
    )
    os.umask(0o077)
    if options.prepare:
        prepare(binary, openssl, options.prepare.resolve())
        return
    for family in options.ip_family or ("ipv4",):
        for mode in options.mode or ("coordinator", "peer"):
            with tempfile.TemporaryDirectory(prefix="patchbay-anonymous-") as directory:
                root = Path(directory) / "config"
                prepare(binary, openssl, root)
                exercise(binary, openssl, root, mode, family)
            print(f"{mode} anonymous chat over {family} passed", flush=True)


if __name__ == "__main__":
    main()
