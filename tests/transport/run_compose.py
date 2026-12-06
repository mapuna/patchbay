"""Build the TLS and peer admission probes and run them with Docker Compose.

Author: Anupam Gupta <mapuna@gmail.com>
Copyright: Anupam Gupta <mapuna@gmail.com>
"""

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

TRANSPORT_DIR = Path(__file__).resolve().parent
TRIPLET = "x64-linux"


def run_compose(project: str, environment: dict[str, str]) -> int:
    command = [
        "docker",
        "compose",
        "--project-name",
        project,
        "--file",
        str(TRANSPORT_DIR / "compose.yaml"),
    ]
    try:
        tests = subprocess.run(
            [*command, "up", "--exit-code-from", "probe-client"],
            env=environment,
            check=False,
        )
    finally:
        cleanup = subprocess.run([*command, "down"], env=environment, check=False)
    return tests.returncode or cleanup.returncode


def build_and_test(
    workspace: Path,
    vcpkg: Path | None,
    manifest: bool,
    openssl_command: str | None,
    nuraft: bool,
) -> int:
    build_dir = workspace / "build"
    credentials = workspace / "credentials"
    configure_env = os.environ.copy()
    configure = [
        "cmake",
        "-S",
        TRANSPORT_DIR,
        "-B",
        build_dir,
        "-DCMAKE_BUILD_TYPE=Release",
    ]
    targets = [
        "patchbay_transport_probe",
        "patchbay_admission_transport_probe",
        "patchbay_peer_node_probe",
    ]
    if nuraft:
        configure.append("-DPATCHBAY_BUILD_NURAFT_PROBE=ON")
        targets.append("patchbay_peer_raft_probe")
    if vcpkg is not None:
        toolchain = vcpkg / "scripts/buildsystems/vcpkg.cmake"
        if not toolchain.is_file():
            raise FileNotFoundError(f"vcpkg toolchain not found: {toolchain}")
        installed = build_dir / "vcpkg_installed" if manifest else vcpkg / "installed"
        configure.extend(
            [
                f"-DCMAKE_TOOLCHAIN_FILE={toolchain}",
                f"-DVCPKG_TARGET_TRIPLET={TRIPLET}",
                f"-DVCPKG_MANIFEST_MODE={'ON' if manifest else 'OFF'}",
                f"-DVCPKG_INSTALLED_DIR={installed}",
            ]
        )
    else:
        configure_env.pop("CMAKE_TOOLCHAIN_FILE", None)
    subprocess.run(configure, env=configure_env, check=True)
    subprocess.run(
        [
            "cmake",
            "--build",
            build_dir,
            "--target",
            *targets,
            "--parallel",
        ],
        env=configure_env,
        check=True,
    )

    if openssl_command is None and vcpkg is not None:
        vcpkg_openssl = installed / TRIPLET / "tools/openssl/openssl"
        if vcpkg_openssl.is_file():
            openssl_command = str(vcpkg_openssl)
    openssl_command = openssl_command or "openssl"
    openssl_path = shutil.which(openssl_command)
    if openssl_path is None:
        raise FileNotFoundError(f"OpenSSL executable not found: {openssl_command}")
    openssl = Path(openssl_path).resolve()

    subprocess.run(
        [
            sys.executable,
            TRANSPORT_DIR / "generate_certificates.py",
            credentials,
            "--openssl",
            openssl,
        ],
        check=True,
    )

    environment = os.environ | {
        "PATCHBAY_PROBE": str(build_dir / "patchbay_transport_probe"),
        "PATCHBAY_ADMISSION_TRANSPORT_PROBE": str(
            build_dir / "patchbay_admission_transport_probe"
        ),
        "PATCHBAY_PEER_NODE_PROBE": str(build_dir / "patchbay_peer_node_probe"),
        "PATCHBAY_OPENSSL": str(openssl),
        "PATCHBAY_TEST_CERTS": str(credentials),
        "PATCHBAY_TEST_USER": f"{os.getuid()}:{os.getgid()}",
        "COMPOSE_PROFILES": "raft" if nuraft else "",
        "PATCHBAY_RUN_RAFT": "yes" if nuraft else "no",
    }
    if nuraft:
        environment["PATCHBAY_PEER_RAFT_PROBE"] = str(
            build_dir / "patchbay_peer_raft_probe"
        )
    return run_compose(workspace.name, environment)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    vcpkg_root = os.environ.get("VCPKG_ROOT")
    parser.add_argument(
        "--dependencies",
        choices=("native", "manifest", "classic"),
        default="classic" if vcpkg_root else "native",
        help="dependency source (default: classic with VCPKG_ROOT, otherwise native)",
    )
    parser.add_argument(
        "--openssl", help="OpenSSL 3 executable for the container tests"
    )
    parser.add_argument(
        "--nuraft", action="store_true", help="run the durable peer voter tests"
    )
    args = parser.parse_args()
    vcpkg = None
    if args.dependencies != "native":
        if not vcpkg_root:
            parser.error("set VCPKG_ROOT to use vcpkg")
        vcpkg = Path(vcpkg_root).resolve()
    if args.nuraft and args.dependencies == "manifest":
        parser.error(
            "--nuraft requires NuRaft and SQLite in a preinstalled SDK or vcpkg"
        )

    try:
        with tempfile.TemporaryDirectory(prefix="patchbay-transport-") as temporary:
            return build_and_test(
                Path(temporary),
                vcpkg,
                args.dependencies == "manifest",
                args.openssl,
                args.nuraft,
            )
    except KeyboardInterrupt:
        return 130
    except (OSError, subprocess.CalledProcessError) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
