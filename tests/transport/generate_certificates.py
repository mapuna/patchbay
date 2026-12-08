"""Generate short-lived credentials for the Patchbay transport probe.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
"""

import argparse
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

EXPECTED_CLIENT_DNS = "node-a.patchbay.test"
SERVER_SAN = "DNS:probe-server,IP:127.0.0.1"


def run_openssl(binary: str, directory: Path, *args: str) -> None:
    result = subprocess.run(
        [binary, *args],
        cwd=directory,
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
    )
    if result.returncode:
        raise RuntimeError(f"OpenSSL {args[0]} failed: {result.stderr.strip()}")


def generate(output: Path, binary: str) -> None:
    """Publish the probe credentials in a new private directory."""
    if output.exists() or output.is_symlink():
        raise FileExistsError(f"credential directory already exists: {output}")

    with tempfile.TemporaryDirectory(dir=output.parent) as temporary:
        directory = Path(temporary)
        for issuer in ("root", "foreign"):
            run_openssl(
                binary,
                directory,
                "req",
                "-new",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-noenc",
                "-subj",
                f"/CN=Patchbay test {issuer} CA",
                "-days",
                "1",
                "-addext",
                "basicConstraints=critical,CA:TRUE,pathlen:0",
                "-addext",
                "keyUsage=critical,keyCertSign,cRLSign",
                "-keyout",
                f"{issuer}.key",
                "-out",
                f"{issuer}.crt",
            )

        fixtures = (
            ("server", "root", "serverAuth", SERVER_SAN),
            ("wrong_server", "root", "serverAuth", "DNS:other-server,IP:127.0.0.2"),
            ("foreign_server", "foreign", "serverAuth", SERVER_SAN),
            ("client", "root", "clientAuth", f"DNS:{EXPECTED_CLIENT_DNS}"),
            ("wrong_client", "root", "clientAuth", "DNS:node-c.patchbay.test"),
            ("uri_client", "root", "clientAuth", f"URI:https://{EXPECTED_CLIENT_DNS}"),
            ("foreign_client", "foreign", "clientAuth", f"DNS:{EXPECTED_CLIENT_DNS}"),
            ("peer-alpha", "root", "serverAuth,clientAuth", "DNS:peer-alpha"),
            ("peer-beta", "root", "serverAuth,clientAuth", "DNS:peer-beta"),
            ("raft-alpha", "root", "serverAuth,clientAuth", "DNS:raft-alpha"),
            ("raft-beta", "root", "serverAuth,clientAuth", "DNS:raft-beta"),
            ("raft-gamma", "root", "serverAuth,clientAuth", "DNS:raft-gamma"),
            ("raft-delta", "root", "serverAuth,clientAuth", "DNS:raft-delta"),
            ("raft-ingress", "root", "serverAuth,clientAuth", "DNS:raft-ingress"),
            ("raft-restart", "root", "serverAuth,clientAuth", "DNS:raft-restart"),
            ("raft-enrolled", "root", "serverAuth,clientAuth", "DNS:raft-enrolled"),
        )
        for serial, (name, issuer, usage, san) in enumerate(fixtures, start=1):
            extensions = directory / f"{name}.ext"
            extensions.write_text(
                "basicConstraints=critical,CA:FALSE\n"
                "keyUsage=critical,digitalSignature\n"
                f"extendedKeyUsage={usage}\nsubjectAltName={san}\n",
                encoding="utf-8",
            )
            run_openssl(
                binary,
                directory,
                "req",
                "-new",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-noenc",
                "-subj",
                f"/CN={name}",
                "-keyout",
                f"{name}.key",
                "-out",
                f"{name}.csr",
            )
            run_openssl(
                binary,
                directory,
                "x509",
                "-req",
                "-in",
                f"{name}.csr",
                "-CA",
                f"{issuer}.crt",
                "-CAkey",
                f"{issuer}.key",
                "-set_serial",
                str(serial),
                "-days",
                "1",
                "-extfile",
                extensions.name,
                "-out",
                f"{name}.crt",
            )

        # publish the completed set together, leaving the ca keys in scratch.
        bundle = directory / "credentials"
        bundle.mkdir(mode=0o700)
        for public_ca in ("root.crt", "foreign.crt"):
            (directory / public_ca).rename(bundle / public_ca)
        for name, _, _, _ in fixtures:
            for suffix in (".key", ".crt"):
                filename = name + suffix
                (directory / filename).rename(bundle / filename)
        bundle.rename(output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("output", type=Path, help="new directory for the credentials")
    parser.add_argument("--openssl", default="openssl", help="OpenSSL 3 executable")
    args = parser.parse_args()
    binary = shutil.which(args.openssl)
    if binary is None:
        parser.error(f"OpenSSL executable not found: {args.openssl}")
    os.umask(0o077)
    try:
        generate(args.output.absolute(), str(Path(binary).resolve()))
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
