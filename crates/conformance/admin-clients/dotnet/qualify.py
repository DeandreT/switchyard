#!/usr/bin/env python3
"""Run the fixed live Atom plan serially from a clean, exact Switchyard commit."""

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import signal
import subprocess
import tomllib
import zipfile


HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
CONFORMANCE = REPO / "crates/conformance"
PINS = CONFORMANCE / "pins"
FIXTURES = CONFORMANCE / "atom-fixtures"
PROJECT = FIXTURES / "dotnet/Switchyard.Conformance.Atom.csproj"
ENTRY = "Switchyard.Conformance.Atom"
PINS_AND_VERSIONS = {"declared-current": "2024-05", "previous": "2021-05"}
DEFAULT_TARGET = "atom_queue_definitions"
BOUNDED_TEST = REPO / "tools/bounded_test.py"
BOUNDED = runpy.run_path(str(BOUNDED_TEST))
TOTAL_SECONDS = 3000


class QualificationInterrupted(SystemExit):
    def __init__(self, signum):
        self.signum = signum
        super().__init__(124 if signum == signal.SIGALRM else 128 + signum)


def interrupt_qualification(signum, _frame):
    raise QualificationInterrupted(signum)


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def read_json(path):
    return json.loads(path.read_text())


def digest(path, algorithm="sha256"):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, algorithm)


def sha(path):
    return digest(path).hexdigest()


def save(output, name, value):
    with (output / name).open("x") as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")


def now():
    return datetime.now(timezone.utc).isoformat()


def git(*args):
    return subprocess.check_output(["git", *args], cwd=REPO, text=True).strip()


def frozen(head):
    require(git("rev-parse", "HEAD") == head and not git("status", "--porcelain"),
            "qualification requires the exact clean commit")
    project_tree = PROJECT.parent
    tracked = set(git("ls-files", str(project_tree)).splitlines())
    require({str(path.relative_to(REPO)) for path in project_tree.rglob("*") if path.is_file()} == tracked,
            "the Atom project directory must contain only tracked files")


def run(output, name, command, seconds, env):
    log = output / f"{name}.log"
    started = now()
    code = None
    try:
        with log.open("x") as stream:
            # The shared launcher owns the child group in this same process.
            # Expiration of the overall timer also interrupts its wait and
            # takes its kill-and-reap path for the active group.
            code = BOUNDED["run"](
                command, seconds, diagnostics=stream, cwd=REPO, env=env,
                stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
            )
    finally:
        save(output, f"{name}.json", {
            "command": command, "timeout_seconds": seconds, "started_utc": started,
            "finished_utc": now(), "exit": code if code is not None and code >= 0 else None,
            "signal": -code if code is not None and code < 0 else None, "log": log.name,
        })
    print(f"{name}: exit={code} ({log})", flush=True)
    if code != 0:
        raise SystemExit(code)
    return log


def prepare_feed(retained, work, output):
    feed = work / "feed"
    feed.mkdir()
    archives = {}
    expected = read_json(HERE / "archives.json")
    for selector in PINS_AND_VERSIONS:
        lock = read_json(PINS / selector / "packages.lock.json")["dependencies"]["net10.0"]
        approval = read_json(PINS / selector / "approved-assets.json")
        packages = {}
        for name, package in lock.items():
            version = package["resolved"]
            filename = f"{name}.{version}.nupkg".lower()
            archive = feed / filename
            if not archive.exists():
                shutil.copyfile(retained / filename, archive)
                archive.chmod(0o400)
            packages[name] = {
                "filename": filename, "version": version, "sha256": sha(archive),
                "locked_content_hash": package["contentHash"],
            }
        for approved in approval["packages"]:
            name = approved["id"]
            data = packages[name]
            require(approved["version"] == data["version"]
                    and data["sha256"] == expected[selector][name]["sha256"],
                    f"{selector}: approved archive differs from expected bytes or version: {name}")
            with zipfile.ZipFile(feed / data["filename"]) as package:
                dll = package.read(approved["runtime_asset"])
            require(hashlib.sha256(dll).hexdigest() == approved["sha256"],
                    f"{selector}: archived runtime asset differs from approval")
            data.update(runtime_asset=approved["runtime_asset"], dll_sha256=approved["sha256"],
                        source_revision=expected[selector][name]["source_revision"])
        archives[selector] = packages
    save(output, "archives", archives)
    return feed, archives


def verify_restored(selector, packages, expected, feed):
    for name, asset in expected.items():
        directory = packages / name.lower() / asset["version"]
        archive = directory / asset["filename"]
        # NuGet's signed-package content hash differs from the whole archive
        # hash. Locked restore checks the former; also prove both archive
        # copies still match the recorded raw bytes and NuGet's raw sidecar.
        content = read_json(directory / ".nupkg.metadata")
        require(content["contentHash"] == asset["locked_content_hash"]
                and Path(content["source"]).resolve() == feed
                and sha(archive) == sha(feed / asset["filename"]) == asset["sha256"]
                and (directory / (asset["filename"] + ".sha512")).read_text().strip()
                == base64.b64encode(digest(archive, "sha512").digest()).decode(),
                f"{selector}: restore custody mismatch for {name}")


def build_pin(head, selector, feed, archives, work, output, env):
    root = work / selector
    env = env | {
        "DOTNET_CLI_HOME": str(root / "cli-home"),
        "NUGET_PACKAGES": str(root / "packages"),
        "NUGET_HTTP_CACHE_PATH": str(root / "http-cache"),
        "NUGET_SCRATCH": str(root / "scratch"),
        "NUGET_PLUGINS_CACHE_PATH": str(root / "plugins-cache"),
    }
    props = [
        "--maxcpucount:2", "/nodeReuse:false", f"-p:AtomSdkSelector={selector}",
        "-p:ImportDirectoryBuildProps=false", "-p:ImportDirectoryBuildTargets=false",
        f"-p:BaseIntermediateOutputPath={root}/obj/",
        f"-p:MSBuildProjectExtensionsPath={root}/obj/",
    ]
    run(output, f"{selector}-restore", [
        "dotnet", "restore", str(PROJECT), "--locked-mode", "--force", "--disable-parallel",
        "--source", str(feed), "--configfile", str(PINS / "NuGet.Config"),
        "-p:NuGetAudit=false", *props,
    ], 180, env)
    verify_restored(selector, root / "packages", archives, feed)
    run(output, f"{selector}-build", [
        "dotnet", "build", str(PROJECT), "--configuration", "Release", "--no-restore",
        "--disable-build-servers", *props, f"-p:OutputPath={root}/bin/",
        "-p:AppendTargetFrameworkToOutputPath=false", f"-p:SourceRevisionId={head}",
        "-p:IncludeSourceRevisionInInformationalVersion=true",
    ], 180, env)
    approval = PINS / selector / "approved-assets.json"
    entry = root / "bin" / f"{ENTRY}.dll"
    files = {str(entry): sha(entry), str(approval): sha(approval)}
    for package in read_json(approval)["packages"]:
        dll = entry.parent / (package["id"] + ".dll")
        require(sha(dll) == package["sha256"], f"unapproved build output {dll}")
        files[str(dll)] = package["sha256"]
    return [str(entry), selector, str(FIXTURES), str(approval), files[str(entry)], files[str(approval)]], files


def protocol_records(lines):
    markers = (
        "SWITCHYARD_ATOM_LAUNCH", "SWITCHYARD_SDK_CUSTODY", "SWITCHYARD_ATOM_HTTPS",
        "SWITCHYARD_ATOM_COMPLETE", "SWITCHYARD_ATOM_EXIT",
    )
    for line in lines:
        marker, space, data = line.partition(" ")
        if space and (marker in markers or
                      (marker.startswith("SWITCHYARD_ATOM_") and marker.endswith("_OBSERVATION"))):
            yield marker, json.loads(data)


def verify_case(log, head, mode, case, entries, runtime_files, archives, nonces):
    lines = log.read_text().splitlines()
    prefix = f"test {case['test']} ... "
    require(sum(line.startswith(prefix) for line in lines) == 1,
            f"{mode}: exact named test did not run once")
    # Serial libtest prints the name without a newline before it runs the test.
    # The first uncaptured log marker can then share the name's line.
    lines = [line.removeprefix(prefix) for line in lines]
    require("ok" in lines and any(line.startswith("test result: ok. 1 passed; 0 failed; 0 ignored;")
                                  for line in lines),
            f"{mode}: expected one named successful test")
    records = list(protocol_records(lines))
    count = len(case["wire"])
    expected_order = (
        ["SWITCHYARD_ATOM_LAUNCH", "SWITCHYARD_SDK_CUSTODY"]
        + ["SWITCHYARD_ATOM_HTTPS"] * count
        + [f"SWITCHYARD_ATOM_{case['observation']}_OBSERVATION", "SWITCHYARD_ATOM_COMPLETE",
           "SWITCHYARD_SDK_CUSTODY", "SWITCHYARD_ATOM_EXIT"]
    )
    require([marker for marker, _ in records] == expected_order * len(entries),
            f"{mode}: missing, extra or out-of-order launch, observations, or completion")
    rows = []
    for index, (entry, selector, _, approval, entry_hash, approval_hash) in enumerate(entries):
        start_at = index * len(expected_order)
        launch, start, *rest = (data for _, data in records[start_at:start_at + len(expected_order)])
        *wire, observation, complete, finish, exit_record = rest
        nonce = launch["nonce"]
        context = f"{mode}/{selector}"
        require(re.fullmatch("[0-9a-f]{64}", nonce) and nonce not in nonces, f"{context}: nonce reused or invalid")
        nonces.add(nonce)
        require(all(record["schema"] == 1 and record["nonce"] == nonce
                    for record in [launch, start, *wire, observation, complete, finish, exit_record]),
                f"{context}: bad record schema or nonce")
        require(all(record["selector"] == selector for record in [launch, observation, complete, exit_record])
                and launch["mode"] == exit_record["mode"] == mode and exit_record["code"] == 0
                and exit_record["signal"] is None and exit_record["timed_out"] is False
                and (launch["entry"], launch["entry_sha256"], launch["approval_sha256"])
                == (entry, entry_hash, approval_hash),
                f"{context}: launch, approval or natural exit mismatch")
        manifest = FIXTURES / "manifest.json"
        require(complete["transport"] == "pinned-loopback-https"
                and complete["response_evidence"] == "live-task-owned-atom-https-owner"
                and complete["fixture_inputs"] == {approval: approval_hash, str(manifest): sha(manifest)}
                and start["kind"] == "start" and finish["kind"] == "complete"
                and start["assemblies"] == finish["assemblies"],
                f"{context}: in-process custody or completion mismatch")
        assemblies = start["assemblies"]
        require([item["role"] for item in assemblies] == ["entry", "service_bus", "core"],
                f"{context}: wrong assembly roles")
        approved = read_json(Path(approval))["packages"]
        for item, package in zip(assemblies, [None, *approved]):
            name = ENTRY if package is None else package["id"]
            path = str(Path(entry).with_name(name + ".dll"))
            require(item["location"] == path and item["sha256"] == runtime_files[path] == sha(Path(path))
                    and item["full_name"].startswith(name + ", Version="),
                    f"{context}: loaded file mismatch: {name}")
            if package is None:
                require(item["informational_version"].endswith("+" + head),
                        f"{context}: entry assembly source revision mismatch")
            else:
                revision = archives[selector][name]["source_revision"]
                require(item["role"] == package["role"] and item["sha256"] == package["sha256"]
                        and item["informational_version"] == f"{package['version']}+{revision}",
                        f"{context}: loaded package identity mismatch: {name}")
        checked_wire = verify_wire(context, selector, case, wire, observation)
        if mode == "finite-topic-definitions":
            require(f"SWITCHYARD_FINITE_GRPC path=finite-topic-{selector} limit_bytes=Some(2147483648) usage_bytes=Some(0)"
                    in lines, f"{context}: exact native finite values missing")
        rows.append({"launch": launch, "wire": checked_wire, "observation": observation,
                     "assemblies": assemblies, "exit": exit_record, "reopened": case["reopened"]})
    return rows


def verify_wire(context, selector, case, wire, observation):
    checked = []
    for (api, request, path, suffix, status), response in zip(case["wire"], wire):
        path = path.format(pin=selector, rules=f"/sdk-rule-writes-{selector}/subscriptions/workers/rules")
        query = f"api-version={PINS_AND_VERSIONS[selector]}{suffix}"
        actual_path, question, actual_query = response["target"].partition("?")
        require(question and actual_path.lower() == path and actual_query == query
                and response["request"] == f"{request} {query}" and response["status"] == status,
                f"{context}: {api}: expected {request} {path}?{query} {status}, got {response}")
        checked.append({"api": api, **response})
    require(observation["requests"] == [item["request"] for item in wire], f"{context}: request mismatch")
    if "paths" in observation:
        require(observation["paths"] == [item["target"].split("?")[0].lower() for item in wire],
                f"{context}: path mismatch")
    if "statuses" in observation:
        require(observation["statuses"] == [item["status"] for item in wire], f"{context}: status mismatch")
    for key, expected in case.get("values", {}).items():
        require(observation[key] == expected, f"{context}: {key} mismatch")
    if case["observation"] == "RULE_READ":
        names = ["$Default", *(f"r{i:03}" for i in range(1, 100)), "Z-Selected"]
        require(observation["names"] == names, f"{context}: ordered rule names mismatch")
    return checked


def qualify(args, output):
    frozen(args.head)
    paths = git(
        "ls-files", str(FIXTURES), str(PINS), str(HERE), "crates/conformance/shared/SdkCustody.cs",
        "crates/server/tests/atom_*", "crates/server/tests/finite_topic_administration.rs",
        "crates/server/tests/admin_tls", "Cargo.lock", "rust-toolchain.toml", ".cargo/config.toml",
        str(BOUNDED_TEST),
    ).splitlines()
    sources = {path: sha(REPO / path) for path in paths}
    save(output, "source", {"head": args.head, "tree": git("rev-parse", "HEAD^{tree}"),
                            "parents": git("show", "-s", "--format=%P", "HEAD").split(),
                            "files": sources})
    work = output / "work"
    work.mkdir()
    scratch = work / "tmp"
    scratch.mkdir()
    env = os.environ.copy()
    env.pop("SWITCHYARD_SDK_DIAGNOSTICS", None)
    for override in ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "RUSTC", "CARGO_BUILD_RUSTC",
                     "CARGO_BUILD_BUILD_DIR"):
        require(override not in env, f"{override} would override repository build inputs")
    env.update(
        TMPDIR=str(scratch), DOTNET_ADD_GLOBAL_TOOLS_TO_PATH="false", DOTNET_PROCESSOR_COUNT="2",
        DOTNET_CLI_TELEMETRY_OPTOUT="1", DOTNET_SKIP_FIRST_TIME_EXPERIENCE="1",
        DOTNET_GENERATE_ASPNET_CERTIFICATE="false", DOTNET_MULTILEVEL_LOOKUP="0",
        DOTNET_CLI_WORKLOAD_UPDATE_NOTIFY_DISABLE="true",
        DOTNET_CLI_USE_MSBUILD_SERVER="0", MSBUILDDISABLENODEREUSE="1", NUGET_FALLBACK_PACKAGES="",
        DOTNET_CLI_HOME=str(work / "cli-home"),
    )
    run(output, "dotnet-version", ["dotnet", "--version"], 20, env)
    channel = tomllib.loads((REPO / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
    toolchain = ["rustup", "run", channel]
    for tool in ("rustc", "cargo"):
        run(output, f"{tool}-version", [*toolchain, tool, "-Vv"], 20, env)
    feed, archives = prepare_feed(args.feed, work, output)
    entries, runtime_files = [], {}
    for selector in PINS_AND_VERSIONS:
        entry, files = build_pin(args.head, selector, feed, archives[selector], work, output, env)
        entries.append(entry)
        runtime_files.update(files)
    save(output, "prelaunch", {"entries": entries, "files": runtime_files})

    plan = read_json(HERE / "plan.json")
    targets = list(dict.fromkeys(case.get("target", DEFAULT_TARGET) for case in plan.values()))
    cargo = run(output, "cargo-artifacts", [
        *toolchain, "cargo", "test", "--locked", "--offline", "-j2", "--color", "never", "--verbose",
        "--target-dir", str(work / "target"), "--config", "profile.dev.debug=0",
        "-p", "server", "--no-run", "--message-format=json",
        *(item for target in targets for item in ("--test", target)),
    ], 1200, env)
    # Reuse the checked-in Cargo artifact selection; separate stderr (compiler
    # progress) from JSON stdout without discarding the original merged log.
    artifacts = output / "cargo-artifacts.jsonl"
    with artifacts.open("x") as stream, cargo.open() as source:
        for line in source:
            if line.startswith("{"):
                stream.write(line)
    executables = {}
    for target in targets:
        with artifacts.open() as stream:
            executable = Path(BOUNDED["cargo_test_executable"](stream, target))
        executables[target] = {"path": str(executable), "sha256": sha(executable)}
    save(output, "native-artifacts", executables)
    nonces, verified = set(), {}
    for mode, case in plan.items():
        log = run(output, mode, [
            executables[case.get("target", DEFAULT_TARGET)]["path"],
            case["test"], "--exact", "--ignored", "--nocapture", "--test-threads=1",
        ], 120, env | {case["env"]: json.dumps(entries)})
        verified[mode] = verify_case(log, args.head, mode, case, entries, runtime_files, archives, nonces)
    require(len(verified) == 8 and len(nonces) == 16, "expected eight joint modes and sixteen distinct launches")
    native_files = {item["path"]: item["sha256"] for item in executables.values()}
    for name, expected in (sources | runtime_files | native_files).items():
        require(sha(REPO / name) == expected, f"qualification input changed: {name}")
    for selector in PINS_AND_VERSIONS:
        verify_restored(selector, work / selector / "packages", archives[selector], feed)
    frozen(args.head)
    save(output, "verified", {"head": args.head, "cases": verified})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--head", required=True, help="full, clean commit to qualify")
    parser.add_argument("--feed", type=Path, required=True, help="offline directory of locked .nupkg archives")
    parser.add_argument("--output", type=Path, required=True, help="new external evidence and build directory")
    args = parser.parse_args()
    args.feed = args.feed.resolve(strict=True)
    output = args.output.resolve()
    require(not output.is_relative_to(REPO), "keep build outputs outside the checkout")
    os.umask(0o077)
    output.mkdir(mode=0o700)
    started = now()
    status = 1
    interrupted_by = None
    for signum in (signal.SIGALRM, signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, interrupt_qualification)
    signal.setitimer(signal.ITIMER_REAL, TOTAL_SECONDS)
    try:
        qualify(args, output)
        status = 0
    except SystemExit as error:
        status = error.code
        if isinstance(error, QualificationInterrupted):
            interrupted_by = signal.Signals(error.signum).name
        raise
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        save(output, "run", {"head": args.head, "started_utc": started, "finished_utc": now(),
                             "timeout_seconds": TOTAL_SECONDS, "exit": status,
                             "interrupted_by": interrupted_by})
    print(f"Verified both administration pins; evidence: {output / 'verified.json'}")


if __name__ == "__main__":
    main()
