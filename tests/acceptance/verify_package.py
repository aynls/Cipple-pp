"""Verify a CPack ZIP and build the installed example without vcpkg."""

from __future__ import annotations

import argparse
import hashlib
import os
import subprocess
import tempfile
import zipfile
from pathlib import Path

from cipple_acceptance.runtime import Child, reserve_ports


def run(*args, cwd: Path, env: dict[str, str], capture: bool = False) -> str:
    process = subprocess.run(
        [str(arg) for arg in args], cwd=cwd, env=env, timeout=120, check=True,
        stdout=subprocess.PIPE if capture else None, text=True, encoding="utf-8",
    )
    return process.stdout or ""


def verify(archive: Path, work: Path) -> None:
    checksum = archive.with_suffix(".zip.sha256").read_text(encoding="ascii").split()[0]
    if hashlib.sha256(archive.read_bytes()).hexdigest() != checksum.lower():
        raise RuntimeError(f"SHA-256 mismatch for {archive.name}")
    with zipfile.ZipFile(archive) as package:
        package.extractall(work)
    prefix = work / archive.stem
    binary = prefix / "bin"
    mode = archive.stem.rsplit("-", 1)[-1]
    build = work / "consumer"
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith(("VCPKG", "CMAKE_", "BOOST"))}
    run("cmake", "-S", prefix / "examples/sdk", "-B", build, "-G", "Ninja",
        f"-DCMAKE_BUILD_TYPE={mode}", f"-DCMAKE_PREFIX_PATH={prefix}", cwd=work, env=env)
    run("cmake", "--build", build, cwd=work, env=env)

    port = str(reserve_ports(1)[0])
    server = Child([str(binary / "cipple_server.exe"), port, "服务.db"], work, env)
    try:
        if not server.wait_for("Listening on", 8):
            raise RuntimeError(server.text())
        for step, expected in enumerate(("<absent>", "功能已启用", "", "<absent>")):
            if step:
                command = ["delete", "demo", "feature"] if step == 3 else ["put", "demo", "feature", expected]
                run(binary / "cipple_client.exe", port, *command, cwd=work, env=env, capture=True)
            value = run(build / "read_feature.exe", port, cwd=work, env=env, capture=True)
            if value != expected + "\n":
                raise RuntimeError(f"step {step}: expected {expected!r}, received {value!r}")
    finally:
        server.kill()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="ZIP produced by the CMake package target")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="Cipple 验收 ") as temp:
        verify(args.archive.resolve(), Path(temp))
    print("Package checksum, standalone SDK build and subscription checks passed")


if __name__ == "__main__":
    main()
