"""Build or verify the Linux x86-64 GNU development download."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile
import tomllib

TARGET = "x86_64-unknown-linux-gnu"
BINARIES = {"switchyard": "server", "switchyardctl": "switchyardctl"}
VERSION = r"[0-9]+\.[0-9]+\.[0-9]+"
TAG = rf"v({VERSION})(?:-[0-9A-Za-z]+(?:[.-][0-9A-Za-z]+)*)?"
NOTICE = re.compile(r"^(license|licence|copying|copyright|notice|unlicense)([._-]|$)", re.I)


def output(*command):
    return subprocess.check_output(command, text=True, env=dict(os.environ, LC_ALL="C"))


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def build(target, evidence):
    evidence.mkdir()
    command = [
        "cargo", "build", "--release", "--locked", "-j", "2", "--target", TARGET,
        "--target-dir", str(target), "-p", "server", "-p", "switchyardctl",
        "--bin", "switchyard", "--bin", "switchyardctl", "--message-format=json", "-v",
    ]
    print(f"Build: {command!r}", flush=True)
    with (evidence / "cargo.jsonl").open("x") as stdout:
        result = subprocess.run(command, stdout=stdout, check=False)
    print(f"Build exit: {result.returncode}", flush=True)
    result.check_returncode()
    binaries = {}
    for line in (evidence / "cargo.jsonl").read_text().splitlines():
        row = json.loads(line)
        item = row.get("target", {})
        name = item.get("name")
        if row["reason"] != "compiler-artifact" or item.get("kind") != ["bin"] or name not in BINARIES:
            continue
        require(row["manifest_path"] == str(Path.cwd() / "crates" / BINARIES[name] / "Cargo.toml"),
                f"Wrong package for {name}")
        profile = row["profile"]
        features = ["default"] if name == "switchyard" else []
        require(not profile["test"] and profile["opt_level"] == "3" and row["features"] == features,
                f"{name} is not an ordinary release build")
        path = Path(row["executable"])
        require(name not in binaries and str(path) in row["filenames"] and path.is_file()
                and path.resolve().is_relative_to(target / TARGET / "release"),
                f"Invalid Cargo executable record for {name}")
        binaries[name] = path
        print(f"Executable: {path} inode={path.stat().st_ino} sha256={digest(path)}")
    require(binaries.keys() == BINARIES.keys(), "Cargo did not emit both release executables")
    return binaries


def licenses(root):
    metadata = json.loads(output("cargo", "metadata", "--locked", "--format-version=1",
                                 "--filter-platform", TARGET))
    packages = {item["id"]: item for item in metadata["packages"]}
    nodes = {item["id"]: item for item in metadata["resolve"]["nodes"]}
    pending = [id_ for id_ in metadata["workspace_members"] if packages[id_]["name"] in BINARIES.values()]
    visited = set()
    notices = root / "licenses"
    notices.mkdir()
    index = []
    while pending:
        id_ = pending.pop()
        if id_ in visited:
            continue
        visited.add(id_)
        pending.extend(dep["pkg"] for dep in nodes[id_]["deps"]
                       if any(kind["kind"] is None for kind in dep["dep_kinds"]))
        package = packages[id_]
        if package["source"] is None:
            continue
        name, version = package["name"], package["version"]
        directory = Path(package["manifest_path"]).parent
        label = f"{name}-{version}"
        destination = notices / label
        for path in directory.rglob("*"):
            if path.is_file() and NOTICE.match(path.name):
                copy = destination / path.relative_to(directory)
                copy.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, copy)
        if package["license_file"]:
            copy = destination / Path(package["license_file"]).name
            copy.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(directory / package["license_file"], copy)
        index.append(f"{label}: {package['license'] or package['license_file']}\n"
                     f"  https://crates.io/crates/{name}/{version}\n"
                     f"  {'Notices in licenses/' + label if destination.exists() else 'See supplemental notices and source.'}")
    rust_docs = Path(output("rustc", "--print", "sysroot").strip()) / "share/doc/rust"
    shutil.copytree(rust_docs / "licenses", notices / "rust")
    shutil.copyfile(rust_docs / "COPYRIGHT-library.html", notices / "rust/COPYRIGHT-library.html")
    (root / "DEPENDENCY-LICENSES.txt").write_text(
        "Rust runtime dependency license declarations (not an SBOM)\n\n" + "\n\n".join(sorted(index)) + "\n"
    )


def runtime(path):
    header = output("readelf", "--file-header", str(path))
    require(re.search(r"Class:\s+ELF64", header) and re.search(r"Machine:\s+.*X86-64", header),
            f"{path.name} is not an x86-64 ELF binary")
    program = output("readelf", "--program-headers", "--wide", str(path))
    loader = re.search(r"Requesting program interpreter: (.+?)\]", program)
    require(loader and loader[1] == "/lib64/ld-linux-x86-64.so.2", "Unexpected Linux GNU loader")
    dynamic = output("readelf", "--dynamic", "--wide", str(path))
    libraries = re.findall(r"\(NEEDED\).*?\[(.*?)\]", dynamic)
    require("libc.so.6" in libraries and "(RPATH)" not in dynamic and "(RUNPATH)" not in dynamic,
            f"Unexpected runtime search path or libc for {path.name}")
    versions = re.findall(r"Name: GLIBC_(\d+(?:\.\d+)+)", output("readelf", "--version-info", str(path)))
    require(versions, f"No glibc ABI requirements found for {path.name}")
    glibc = max(versions, key=lambda version: tuple(map(int, version.split("."))))
    return f"{path.name}: loader {loader[1]}; needed {', '.join(libraries)}; newest glibc symbol {glibc}"


def package(args):
    require(platform.system() == "Linux" and platform.machine() == "x86_64", "Build on Linux x86-64")
    base_version = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]["package"]["version"]
    source = output("git", "rev-parse", "HEAD").strip()
    require(source == args.commit, "Checkout does not match the selected commit")
    if args.tag:
        match = re.fullmatch(TAG, args.tag)
        require(match and match[1] == base_version, "Tag must match the workspace version (suffix allowed)")
    # The guide describes this workflow, even when building an older tag.
    operator_guide = Path(__file__).resolve().with_name("release") / "README.md"
    documents = (Path("LICENSE"), Path("tools/release/NOTICES.txt"), operator_guide)
    for document in documents:
        require(document.is_file(), f"Missing package document: {document}")
    version = args.tag or f"v{base_version}-ci.g{source[:12]}"
    name = f"switchyard-{version}-{TARGET}"
    args.output.mkdir()
    binaries = build(args.target, args.evidence)
    with tempfile.TemporaryDirectory(dir=args.output.parent) as tmp:
        root = Path(tmp) / name
        root.mkdir()
        for binary, path in binaries.items():
            shutil.copyfile(path, root / binary)
            (root / binary).chmod(0o755)
        for document in documents:
            shutil.copyfile(document, root / document.name)
        licenses(root)
        info = [f"Version: {version}", f"Commit: {source}", f"Target: {TARGET}",
                f"Builder: {output('getconf', 'GNU_LIBC_VERSION').strip()}",
                output("rustc", "--version").strip(), output("cargo", "--version").strip(),
                *(runtime(root / item) for item in BINARIES)]
        (root / "BUILD-INFO.txt").write_text("\n".join(info) + "\n")
        archive = args.output / f"{name}.tar.gz"
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(root, arcname=name)
    (args.output / "SHA256SUMS").write_text(f"{digest(archive)}  {archive.name}\n")
    print(archive.name)


def verify(directory):
    require(platform.system() == "Linux" and platform.machine() == "x86_64", "Verify on Linux x86-64")
    sums = (directory / "SHA256SUMS").read_text()
    match = re.fullmatch(rf"([0-9a-f]{{64}})  (switchyard-{TAG}-{TARGET}\.tar\.gz)\n", sums)
    require(match, "Unexpected checksum manifest")
    archive = directory / match[2]
    require(set(directory.iterdir()) == {directory / "SHA256SUMS", archive}, "Unexpected package files")
    require(digest(archive) == match[1], "Archive checksum mismatch")
    print(sums, end="")
    print(f"Smoke host: {output('getconf', 'GNU_LIBC_VERSION').strip()}", flush=True)
    with tempfile.TemporaryDirectory(dir=directory.parent) as tmp:
        with tarfile.open(archive, "r:gz") as tar:
            tar.list(verbose=True)
            tar.extractall(tmp, filter="data")
        root = Path(tmp) / archive.name.removesuffix(".tar.gz")
        print((root / "BUILD-INFO.txt").read_text(), flush=True)
        env = {"PATH": "/usr/bin:/bin", "HOME": tmp, "LC_ALL": "C"}
        for binary in BINARIES:
            path = root / binary
            require(path.is_file() and not path.is_symlink() and stat.S_IMODE(path.stat().st_mode) == 0o755,
                    f"{binary} is missing or has incorrect executable permissions")
            print(runtime(path))
            for option in ("--help", "--version"):
                result = subprocess.check_output([str(path), option], text=True, cwd=tmp, env=env, timeout=10)
                require(binary in result, f"Unexpected {binary} {option} output")
                print(f"{binary} {option}: {result.splitlines()[0]}")
        subprocess.run([str(root / "switchyardctl"), "compatibility"], cwd=tmp, env=env, timeout=10, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    stages = parser.add_subparsers(dest="stage", required=True)
    create = stages.add_parser("build")
    create.add_argument("--target", type=Path, required=True)
    create.add_argument("--output", type=Path, required=True)
    create.add_argument("--evidence", type=Path, required=True)
    create.add_argument("--commit", required=True)
    create.add_argument("--tag")
    check = stages.add_parser("verify")
    check.add_argument("directory", type=Path)
    args = parser.parse_args()
    if args.stage == "build":
        args.target = args.target.resolve()
        args.output = args.output.resolve()
        args.evidence = args.evidence.resolve()
        package(args)
    else:
        verify(args.directory.resolve())


if __name__ == "__main__":
    main()
