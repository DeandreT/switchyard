import copy
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import shutil
import signal
import sys
import tempfile
import unittest
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location("cargo_handoff", Path(__file__).parents[1] / "cargo_handoff.py")
guard = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(guard)
FIXTURE_SPEC = importlib.util.spec_from_file_location("cargo_handoff_fixture", Path(__file__).with_name("cargo_handoff_fixture.py"))
fixture = importlib.util.module_from_spec(FIXTURE_SPEC)
FIXTURE_SPEC.loader.exec_module(fixture)


class HandoffTests(unittest.TestCase):
    toolchain = {"cargo": "cargo pinned\n", "rustc": "rustc pinned\n"}

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.root = self.base / "worktree"
        self.root.mkdir()
        (self.root / "Cargo.toml").write_text('[workspace]\nresolver="3"\nmembers=["api","consumer","independent"]\n')
        for name in ("api", "consumer", "independent"):
            path = self.root / name
            (path / "src").mkdir(parents=True)
            dependency = '\n[dependencies]\napi={path="../api"}\n' if name == "consumer" else ""
            (path / "Cargo.toml").write_text(f'[package]\nname="{name}"\nversion="0.1.0"\nedition="2024"\n{dependency}')
            (path / "src/lib.rs").write_text("pub fn value()->u32 { 1 }\n")
        (self.root / "Cargo.lock").write_text("version = 4\n" + "".join(f'\n[[package]]\nname="{name}"\nversion="0.1.0"\n' for name in ("api", "consumer", "independent")))
        self.target = self.base / "owned" / "target"
        self.target.parent.mkdir()
        # Never read the host's real Cargo home or inherit a caller wrapper.
        self.cargo_home = self.base / "cargo-home"
        environment = {key: value for key, value in os.environ.items() if key not in {variable for variables in guard.WRAPPERS.values() for variable in variables}}
        environment["CARGO_HOME"] = str(self.cargo_home)
        isolated = patch.dict(os.environ, environment, clear=True)
        isolated.start()
        self.addCleanup(isolated.stop)

    def guarded_run(self, receipt, original):
        with patch.object(guard, "target_path", return_value=self.target), patch.object(guard.os, "sched_getaffinity", return_value={14, 15}), patch.object(guard, "pinned_toolchain", return_value=self.toolchain), patch.object(guard, "original_process", side_effect=original):
            guard.run(self.root, self.target, ["cargo", "test", "--workspace"], receipt, 0, 10)

    def user_config(self, body):
        self.cargo_home.mkdir(exist_ok=True)
        path = self.cargo_home / "config.toml"
        path.write_text(body)
        return path

    def test_user_level_wrappers_are_neutralized_in_child_and_recorded(self):
        config = self.user_config('[build]\nrustc-wrapper="/opt/sccache"\nrustc-workspace-wrapper="/opt/workspace-wrapper"\nrustflags=["-C", "debuginfo=1"]\n')
        variables = {"RUSTC_WRAPPER": "", "CARGO_BUILD_RUSTC_WRAPPER": "", "RUSTC_WORKSPACE_WRAPPER": "", "CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER": ""}
        with patch.object(guard, "target_path", return_value=self.target):
            guard.initialize(self.root, self.target)
        environments = []

        def original(command, root, environment, directory, name, timeout):
            environments.append({key: environment.get(key) for key in variables})
            self.target.mkdir(exist_ok=True)
            (self.target / "CACHEDIR.TAG").write_text("test double of Cargo's own cache tag\n")
            return {"command": command, "exit_code": 0}

        self.guarded_run(self.base / "first", original)
        (self.root / "api/src/lib.rs").write_text("pub fn value()->u32 { 2 }\n")
        self.guarded_run(self.base / "second", original)
        self.assertEqual(len(environments), 4)
        self.assertTrue(all(environment == variables for environment in environments))
        for phase in ("first", "second"):
            report = guard.read_json(self.base / phase / "receipt.json")
            self.assertTrue(report["accepted"])
            self.assertEqual(report["neutralized_wrappers"], {"files": {str(config): ["rustc-workspace-wrapper", "rustc-wrapper"]}, "environment": variables})
        self.assertEqual(guard.read_json(self.base / "second/receipt.json")["invalidated"], ["api", "consumer"])
        with self.assertRaisesRegex(guard.Refused, "not neutralized"):
            guard.configuration(self.root, {"CARGO_HOME": str(self.cargo_home)})
        self.user_config('[build]\nrustc-wrapper="/opt/sccache"\n')
        files, neutralized, targets = guard.scan_configuration(self.root, {"CARGO_HOME": str(self.cargo_home)})
        self.assertEqual(neutralized, {"files": {str(config): ["rustc-wrapper"]}, "environment": {"CARGO_BUILD_RUSTC_WRAPPER": "", "RUSTC_WRAPPER": ""}})
        self.assertEqual(list(files), [str(config)])
        self.assertEqual(targets, {})

    def test_user_level_target_rustflags_and_linker_stay_in_effect_recorded_and_fingerprinted(self):
        environment = {"CARGO_HOME": str(self.cargo_home)}
        rustflags = '[target.x86_64-unknown-linux-gnu]\nrustflags=["-C", "link-arg=-fuse-ld=mold"]\n'
        config = self.user_config('[build]\nrustc-wrapper="/opt/sccache"\n\n' + rustflags)
        with patch.object(guard, "target_path", return_value=self.target):
            guard.initialize(self.root, self.target)
        environments = []

        def original(command, root, environment, directory, name, timeout):
            environments.append(dict(environment))
            self.target.mkdir(exist_ok=True)
            (self.target / "CACHEDIR.TAG").write_text("test double of Cargo's own cache tag\n")
            return {"command": command, "exit_code": 0}

        self.guarded_run(self.base / "rustflags", original)
        report = guard.read_json(self.base / "rustflags/receipt.json")
        self.assertTrue(report["accepted"])
        self.assertEqual(report["user_target_settings"], {str(config): {"x86_64-unknown-linux-gnu": {"rustflags": ["-C", "link-arg=-fuse-ld=mold"]}}})
        self.assertEqual(report["neutralized_wrappers"]["files"], {str(config): ["rustc-wrapper"]})
        self.assertFalse(any(key.startswith("CARGO_TARGET_X86") or key == "RUSTFLAGS" for key in environments[0]))
        recorded = guard.configuration(self.root, dict(environment, RUSTC_WRAPPER="", CARGO_BUILD_RUSTC_WRAPPER=""))
        self.assertEqual(recorded["user_target_settings"], report["user_target_settings"])
        before = self.snapshot_with(environment, rustflags)
        for changed in (rustflags.replace("mold", "lld"), '[target.x86_64-unknown-linux-gnu]\nlinker="/usr/bin/clang"\n', '[target.aarch64-unknown-linux-gnu]\nlinker="aarch64-linux-gnu-gcc"\nrustflags="-C target-cpu=native"\n'):
            after = self.snapshot_with(environment, changed)
            self.assertNotEqual(before["global"], after["global"])
            self.assertEqual(guard.invalidated(before, after), ["api", "consumer", "independent"])
        self.user_config('[target.x86_64-unknown-linux-gnu]\nlinker="/usr/bin/clang"\n')
        self.guarded_run(self.base / "linker", original)
        report = guard.read_json(self.base / "linker/receipt.json")
        self.assertTrue(report["accepted"])
        self.assertEqual(report["invalidated"], ["api", "consumer", "independent"])
        self.assertEqual(report["user_target_settings"], {str(config): {"x86_64-unknown-linux-gnu": {"linker": "/usr/bin/clang"}}})
        self.assertEqual(report["neutralized_wrappers"], {"files": {}, "environment": {}})

    def test_cargo_home_resolution_matches_cargo_and_refuses_repository_homes(self):
        user_home = self.base / "user"
        with patch.object(guard.Path, "home", return_value=user_home):
            self.assertEqual(guard.cargo_home(self.root, {"CARGO_HOME": ""}), user_home / ".cargo")
            self.assertEqual(guard.cargo_home(self.root, {}), user_home / ".cargo")
            (user_home / ".cargo").mkdir(parents=True)
            (user_home / ".cargo/config.toml").write_text('[build]\nrustc-wrapper="/opt/sccache"\n')
            self.assertEqual(list(guard.scan_configuration(self.root, {"CARGO_HOME": ""})[1]["files"]), [str(user_home / ".cargo/config.toml")])
            for relative in ("cargo-home", "./.cargo", "../cargo-home"):
                with self.assertRaisesRegex(guard.Refused, "relative CARGO_HOME"):
                    guard.configuration(self.root, {"CARGO_HOME": relative})
            for directory in (self.root / ".cargo", self.base / ".cargo", self.root / "api/../.cargo"):
                with self.assertRaisesRegex(guard.Refused, "repository or ancestor"):
                    guard.configuration(self.root, {"CARGO_HOME": str(directory)})
            # The default user home stays valid for a checkout inside the user's home directory.
            checkout = user_home / "projects/worktree"
            shutil.copytree(self.root, checkout)
            self.assertEqual(guard.cargo_home(checkout, {}), user_home / ".cargo")
            self.assertEqual(guard.cargo_home(checkout, {"CARGO_HOME": str(user_home / ".cargo")}), user_home / ".cargo")
            with self.assertRaisesRegex(guard.Refused, "repository or ancestor"):
                guard.cargo_home(checkout, {"CARGO_HOME": str(user_home / "projects/.cargo")})
        repository = self.root / ".cargo"
        repository.mkdir()
        (repository / "config.toml").write_text('[target.x86_64-unknown-linux-gnu]\nrustflags=["-C", "link-arg=-fuse-ld=mold"]\n')
        with self.assertRaisesRegex(guard.Refused, "repository or ancestor"):
            guard.configuration(self.root, {"CARGO_HOME": str(repository)})

    def snapshot_with(self, environment, body):
        self.user_config(body)
        return guard.snapshot(self.root, ["cargo", "test", "--workspace"], environment, {"cargo": "pinned", "rustc": "pinned"})

    def test_unsupported_or_repository_target_tables_still_refuse(self):
        environment = {"CARGO_HOME": str(self.cargo_home)}
        for body, reason in (('[target.x86_64-unknown-linux-gnu]\nrunner="qemu"\n', "target settings"), ('[target.x86_64-unknown-linux-gnu]\nrustflags=["-C", "debuginfo=1"]\nrustdocflags=["--cfg", "docs"]\n', "target settings"), ('[target."cfg(unix)"]\nrustflags=["-C", "debuginfo=1"]\n', "target table"), ('[target.x86_64-unknown-linux-gnu]\nrustflags=["-C", "debuginfo=1"]\nextra="value"\n', "target settings"), ('[target.x86_64-unknown-linux-gnu]\n', "target settings"), ('[target.x86_64-unknown-linux-gnu]\nlinker=["cc"]\n', "linker"), ('[target.x86_64-unknown-linux-gnu]\nrustflags=[1]\n', "rustflags"), ('[target.x86_64-unknown-linux-gnu.mold]\nrustflags=["-C", "debuginfo=1"]\n', "target settings"), ('target="x86_64-unknown-linux-gnu"\n', "target configuration")):
            self.user_config(body)
            with self.assertRaisesRegex(guard.Refused, reason):
                guard.configuration(self.root, environment)
        (self.cargo_home / "config.toml").unlink()
        repository = self.root / ".cargo"
        repository.mkdir()
        (repository / "config.toml").write_text('[target.x86_64-unknown-linux-gnu]\nrustflags=["-C", "link-arg=-fuse-ld=mold"]\n')
        with self.assertRaisesRegex(guard.Refused, "unsupported Cargo configuration"):
            guard.configuration(self.root, environment)
        flags = guard.configuration(self.base, dict(environment, RUSTFLAGS="-C debuginfo=1", CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER="clang"))
        self.assertEqual(flags["environment"]["RUSTFLAGS"], "-C debuginfo=1")
        self.assertEqual(flags["environment"]["CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER"], "clang")

    def test_repository_frontend_flags_are_fingerprinted_without_overriding_user_targets(self):
        body = (Path(__file__).parents[2] / ".cargo/config.toml").read_text()
        directory = self.root / ".cargo"
        directory.mkdir()
        config = directory / "config.toml"
        config.write_text(body)
        user_config = self.user_config('[target.x86_64-unknown-linux-gnu]\nrustflags=["-C", "link-arg=-fuse-ld=mold"]\n')
        environment = {"CARGO_HOME": str(self.cargo_home)}
        recorded = guard.configuration(self.root, environment)
        self.assertEqual(recorded["files"][str(config)], guard.digest(body.encode()))
        self.assertIn(str(user_config), recorded["user_target_settings"])
        config.write_text(body + 'linker="cc"\n')
        with self.assertRaisesRegex(guard.Refused, "unsupported Cargo configuration"):
            guard.configuration(self.root, environment)
        config.unlink()
        ancestor = self.base / ".cargo"
        ancestor.mkdir()
        (ancestor / "config.toml").write_text(body)
        with self.assertRaisesRegex(guard.Refused, "unsupported Cargo configuration"):
            guard.configuration(self.root, environment)

    def test_active_cargo_and_rustc_must_match_the_dated_pin(self):
        pin = self.root / "rust-toolchain.toml"
        pin.write_text('[toolchain]\nchannel="nightly"\n')
        with self.assertRaisesRegex(guard.Refused, "dated nightly"):
            guard.pinned_toolchain(self.root, {})
        channel = "nightly-2026-10-01"
        pin.write_text(f'[toolchain]\nchannel="{channel}"\n')
        checked = []

        def versions(command, **kwargs):
            checked.append(command)
            return self.toolchain[command[-2]]

        with patch.object(guard.subprocess, "check_output", side_effect=versions):
            self.assertEqual(guard.pinned_toolchain(self.root, {}), self.toolchain)
        self.assertEqual(checked, [["rustup", "run", channel, "cargo", "-Vv"], ["cargo", "-Vv"], ["rustup", "run", channel, "rustc", "-Vv"], ["rustc", "-Vv"]])
        with patch.object(guard.subprocess, "check_output", side_effect=[self.toolchain["cargo"]] * 2 + [self.toolchain["rustc"], "different rustc"]):
            with self.assertRaisesRegex(guard.Refused, "active rustc"):
                guard.pinned_toolchain(self.root, {})

    def test_wrapper_with_other_unsupported_settings_or_outside_cargo_home_still_refuses(self):
        def original(command, root, environment, directory, name, timeout):
            self.fail("refused configuration reached Cargo")

        with patch.object(guard, "target_path", return_value=self.target):
            guard.initialize(self.root, self.target)
        wrapper = '[build]\nrustc-wrapper="/opt/sccache"\n'
        for body, reason in ((wrapper + 'target-dir="/elsewhere"\n', "layout/tool"), (wrapper + 'rustc="/opt/rustc"\n', "layout/tool"), (wrapper + '\n[target.x86_64-unknown-linux-gnu]\nrustflags=["-C", "link-arg=-fuse-ld=mold"]\nrunner="qemu"\n', "target settings"), (wrapper + '\n[env]\nVALUE="1"\n', "unsupported Cargo configuration")):
            self.user_config(body)
            with self.assertRaisesRegex(guard.Refused, reason):
                self.guarded_run(self.base / ("refused-" + guard.digest(body)[:8]), original)
        self.user_config(wrapper)
        with patch.dict(os.environ, {"RUSTC_WRAPPER": "/opt/sccache"}):
            with self.assertRaisesRegex(guard.Refused, "wrappers"):
                self.guarded_run(self.base / "caller-wrapper", original)
        (self.cargo_home / "config.toml").unlink()
        repository = self.root / ".cargo"
        repository.mkdir()
        (repository / "config.toml").write_text(wrapper)
        with self.assertRaisesRegex(guard.Refused, "layout/tool"):
            self.guarded_run(self.base / "repository-wrapper", original)
        self.assertFalse(guard.read_json(self.target.parent / guard.MARKER)["pending"])

    def snapshot(self, command=None):
        with patch.object(guard, "configuration", return_value={}):
            return guard.snapshot(self.root, command or ["cargo", "test", "--workspace"], {}, {"cargo": "pinned", "rustc": "pinned"})

    def test_content_change_invalidates_owned_reverse_dependents_without_timestamp_change(self):
        before = self.snapshot()
        path = self.root / "api/src/lib.rs"
        timestamp = path.stat().st_mtime_ns
        path.write_text("pub fn value()->u32 { 2 }\n")
        os.utime(path, ns=(timestamp, timestamp))
        after = self.snapshot()
        self.assertNotEqual(before["source"], after["source"])
        self.assertEqual(guard.invalidated(before, after), ["api", "consumer"])
        self.assertEqual(guard.invalidated(after, after), [])

    def test_profile_feature_toolchain_and_root_inputs_invalidate_all_owned_packages(self):
        before = self.snapshot()
        for command in (["cargo", "test", "--release"], ["cargo", "test", "--all-features"], ["cargo", "test", "--features", "api/new"], ["cargo", "clippy", "--workspace"], ["cargo", "test", "-p", "api"], ["cargo", "test", "--workspace", "--all-targets"], ["cargo", "test", "--workspace", "--lib"]):
            self.assertEqual(guard.invalidated(before, self.snapshot(command)), ["api", "consumer", "independent"])
        changed = copy.deepcopy(before)
        changed["global"] = "changed toolchain/configuration"
        self.assertEqual(guard.invalidated(before, changed), ["api", "consumer", "independent"])
        lock = self.root / "Cargo.lock"
        lock.write_text(lock.read_text() + "\n# changed lock input\n")
        self.assertEqual(guard.invalidated(before, self.snapshot()), ["api", "consumer", "independent"])

    def test_identical_content_in_another_worktree_invalidates_all_owned_packages(self):
        before = self.snapshot()
        other = self.base / "other-worktree"
        shutil.copytree(self.root, other)
        with patch.object(guard, "configuration", return_value={}):
            after = guard.snapshot(other, ["cargo", "test", "--workspace"], {}, {"cargo": "pinned", "rustc": "pinned"})
        self.assertEqual(before["source"], after["source"])
        self.assertEqual(before["packages"], after["packages"])
        self.assertNotEqual(before["global"], after["global"])
        self.assertEqual(guard.invalidated(before, after), ["api", "consumer", "independent"])

    def test_exact_workspace_version_inheritance_is_supported_but_ambiguity_refuses(self):
        manifest = self.root / "Cargo.toml"
        manifest.write_text(manifest.read_text() + '\n[workspace.package]\nversion="0.1.0"\n')
        package = self.root / "api/Cargo.toml"
        original = package.read_text()
        package.write_text(original.replace('version="0.1.0"', 'version.workspace=true'))
        self.assertEqual(guard.workspace(self.root)[0]["api"], "api")
        for version in ('{workspace=false}', '{workspace=true, extra="unknown"}', 'false', '"0.2.0"'):
            package.write_text(original.replace('version="0.1.0"', "version=" + version))
            with self.assertRaises(guard.Refused):
                guard.workspace(self.root)
        package.write_text(original.replace('version="0.1.0"', 'version.workspace=true'))
        manifest.write_text(manifest.read_text().replace('version="0.1.0"', 'version={workspace=true}'))
        with self.assertRaisesRegex(guard.Refused, "package version required"):
            guard.workspace(self.root)

    def test_owned_lock_names_refuse_registry_git_other_version_and_duplicate_collisions(self):
        lock = self.root / "Cargo.lock"
        original = lock.read_text()
        api = '\n[[package]]\nname="api"\nversion="0.1.0"\n'
        extras = (api + 'source="registry+https://example.invalid/index"\n', api + 'source="git+https://example.invalid/repo#012345"\n', api.replace('"0.1.0"', '"0.2.0"'), api)
        for extra in extras:
            lock.write_text(original + extra)
            with self.assertRaisesRegex(guard.Refused, "ambiguous locked"):
                guard.workspace(self.root)
        for source in ('source="registry+https://example.invalid/index"\n', 'source="git+https://example.invalid/repo#012345"\n', 'checksum="uncertain"\n'):
            lock.write_text(original.replace(api, api + source))
            with self.assertRaisesRegex(guard.Refused, "version/source mismatch"):
                guard.workspace(self.root)
        lock.write_text(original.replace(api, ""))
        with self.assertRaisesRegex(guard.Refused, "ambiguous locked"):
            guard.workspace(self.root)

    def test_locked_name_collision_refuses_before_any_cleanup_or_original_command(self):
        with patch.object(guard, "target_path", return_value=self.target):
            guard.initialize(self.root, self.target)
        lock = self.root / "Cargo.lock"
        lock.write_text(lock.read_text() + '\n[[package]]\nname="api"\nversion="9.0.0"\n')
        with patch.object(guard, "target_path", return_value=self.target), patch.object(guard.os, "sched_getaffinity", return_value={14, 15}), patch.object(guard, "pinned_toolchain", return_value=self.toolchain), patch.object(guard, "original_process") as original:
            with self.assertRaisesRegex(guard.Refused, "ambiguous locked"):
                guard.run(self.root, self.target, ["cargo", "test", "--workspace"], self.base / "collision-receipt", 0, 10)
        original.assert_not_called()
        self.assertFalse(guard.read_json(self.target.parent / guard.MARKER)["pending"])
        self.assertFalse(self.target.exists())

    def test_unmapped_shared_input_change_invalidates_all_even_with_preserved_timestamp(self):
        path = self.root / "shared.bin"
        path.write_bytes(b"first body")
        timestamp = path.stat().st_mtime_ns
        before = self.snapshot()
        path.write_bytes(b"other body")
        os.utime(path, ns=(timestamp, timestamp))
        after = self.snapshot()
        self.assertEqual(before["packages"], after["packages"])
        self.assertNotEqual(before["global"], after["global"])
        self.assertEqual(guard.invalidated(before, after), ["api", "consumer", "independent"])

    def test_package_manifest_change_and_pending_receipt_force_safe_invalidation(self):
        before = self.snapshot()
        path = self.root / "api/Cargo.toml"
        path.write_text(path.read_text() + '\n[features]\nnew=[]\n')
        after = self.snapshot()
        self.assertEqual(guard.invalidated(before, after), ["api", "consumer"])
        self.assertEqual(guard.invalidated(after, after, pending=True), ["api", "consumer", "independent"])

    def test_unknown_target_is_never_claimed_and_existing_evidence_is_not_removed(self):
        self.target.mkdir()
        (self.target / "retained.json").write_text("{}\n")
        with patch.object(guard, "target_path", return_value=self.target):
            with self.assertRaisesRegex(guard.Refused, "empty"):
                guard.initialize(self.root, self.target)
        self.assertTrue((self.target / "retained.json").exists())
        self.assertFalse((self.target.parent / guard.MARKER).exists())

    def test_absent_target_gets_external_path_uid_and_exact_package_ownership(self):
        with patch.object(guard, "target_path", return_value=self.target):
            guard.initialize(self.root, self.target)
        marker = guard.read_json(self.target.parent / guard.MARKER)
        self.assertEqual(marker["uid"], os.getuid())
        self.assertEqual(marker["target"], str(self.target))
        self.assertEqual(marker["layout"], {name: name for name in ("api", "consumer", "independent")})
        self.assertIsNone(marker["snapshot"])
        self.assertFalse(self.target.exists())
        self.assertEqual(marker["version"], 2)

    def test_existing_empty_target_and_foreign_parent_are_never_adopted(self):
        self.target.mkdir()
        with patch.object(guard, "target_path", return_value=self.target):
            with self.assertRaisesRegex(guard.Refused, "absent target"):
                guard.initialize(self.root, self.target)
        self.target.rmdir()
        foreign = self.target.parent / "retained-evidence"
        foreign.write_text("do not adopt\n")
        with patch.object(guard, "target_path", return_value=self.target):
            with self.assertRaisesRegex(guard.Refused, "empty owned parent"):
                guard.initialize(self.root, self.target)
        self.assertEqual(foreign.read_text(), "do not adopt\n")
        self.assertFalse((self.target.parent / guard.MARKER).exists())

    def test_pristine_bootstrap_never_invokes_cleanup_before_first_cargo_command(self):
        with patch.object(guard, "target_path", return_value=self.target):
            guard.initialize(self.root, self.target)
        receipt = self.base / "bootstrap-receipt"
        commands = []
        def original(command, root, environment, directory, name, timeout):
            commands.append(command)
            self.assertFalse(self.target.exists())
            self.assertEqual({path.name for path in self.target.parent.iterdir()}, {guard.MARKER, guard.GUARD})
            self.target.mkdir()
            (self.target / "CACHEDIR.TAG").write_text("test double of Cargo's own cache tag\n")
            return {"command": command, "exit_code": 0}

        with patch.object(guard, "target_path", return_value=self.target), patch.object(guard.os, "sched_getaffinity", return_value={14, 15}), patch.object(guard, "pinned_toolchain", return_value=self.toolchain), patch.object(guard, "configuration", return_value={}), patch.object(guard, "original_process", side_effect=original):
            guard.run(self.root, self.target, ["cargo", "test", "--workspace"], receipt, 0, 10)
        self.assertEqual(len(commands), 1)
        self.assertEqual(commands[0][:2], ["cargo", "test"])
        report = guard.read_json(receipt / "receipt.json")
        self.assertTrue(report["pristine_bootstrap"])
        self.assertEqual(report["invalidated"], [])
        self.assertTrue(report["accepted"])
        self.assertEqual((self.target / "CACHEDIR.TAG").read_text(), "test double of Cargo's own cache tag\n")
        self.assertFalse((self.target / guard.MARKER).exists())
        self.assertTrue((self.target.parent / guard.GUARD).exists())

    def test_foreign_initial_entry_and_untagged_interrupted_bootstrap_refuse(self):
        with patch.object(guard, "target_path", return_value=self.target):
            guard.initialize(self.root, self.target)
        marker = guard.read_json(self.target.parent / guard.MARKER)
        foreign = self.target.parent / "foreign"
        foreign.write_text("retained foreign input\n")
        with self.assertRaisesRegex(guard.Refused, "foreign entry"):
            guard.owner_entries(self.target)
        foreign.unlink()
        self.target.mkdir()
        with self.assertRaisesRegex(guard.Refused, "foreign initial target"):
            guard.pristine_bootstrap(self.target, marker)
        marker["pending"] = True
        with self.assertRaisesRegex(guard.Refused, "Cargo-tagged cleanup"):
            guard.pristine_bootstrap(self.target, marker)
        (self.target / "CACHEDIR.TAG").write_text("invalid tag retained for Cargo's own validation\n")
        self.assertFalse(guard.pristine_bootstrap(self.target, marker))
        self.assertEqual(guard.invalidated(None, self.snapshot(), pending=True), ["api", "consumer", "independent"])
        marker["snapshot"] = self.snapshot()
        self.target.rename(self.target.with_name("retained-interrupted-target"))
        with self.assertRaisesRegex(guard.Refused, "populated target is missing"):
            guard.pristine_bootstrap(self.target, marker)

    def test_initial_success_without_a_cargo_created_target_tag_is_not_accepted(self):
        with patch.object(guard, "target_path", return_value=self.target):
            guard.initialize(self.root, self.target)
        receipt = self.base / "untagged-receipt"
        def original(command, root, environment, directory, name, timeout):
            self.target.mkdir()
            return {"command": command, "exit_code": 0}

        with patch.object(guard, "target_path", return_value=self.target), patch.object(guard.os, "sched_getaffinity", return_value={14, 15}), patch.object(guard, "pinned_toolchain", return_value=self.toolchain), patch.object(guard, "configuration", return_value={}), patch.object(guard, "original_process", side_effect=original):
            with self.assertRaisesRegex(guard.Refused, "Cargo did not create"):
                guard.run(self.root, self.target, ["cargo", "test", "--workspace"], receipt, 0, 10)
        self.assertFalse(guard.read_json(receipt / "receipt.json")["accepted"])
        self.assertTrue(guard.read_json(self.target.parent / guard.MARKER)["pending"])
        self.assertFalse((self.target / "CACHEDIR.TAG").exists())

    def test_guard_and_each_observed_cargo_lock_refuse_an_active_owner(self):
        with guard.exclusive(self.target.parent / guard.GUARD):
            with self.assertRaisesRegex(guard.Refused, "active lock"):
                with guard.exclusive(self.target.parent / guard.GUARD):
                    self.fail("second guard admitted")
        for name in guard.LOCKS:
            path = self.target / "debug" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("w") as owner:
                fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaisesRegex(guard.Refused, "active lock"):
                    guard.idle_target(self.target)
            guard.idle_target(self.target)

    def test_symlinked_inputs_locks_and_external_dependencies_are_refused(self):
        source = self.root / "api/src/extra.rs"
        source.symlink_to(self.root / "consumer/src/lib.rs")
        with self.assertRaisesRegex(guard.Refused, "regular file"):
            self.snapshot()
        source.unlink()
        lock = self.target.parent / guard.GUARD
        lock.symlink_to(self.root / "Cargo.toml")
        with self.assertRaisesRegex(guard.Refused, "symlinked lock"):
            with guard.exclusive(lock):
                self.fail("symlink admitted")
        manifest = self.root / "api/Cargo.toml"
        manifest.write_text(manifest.read_text() + '\n[dependencies]\noutside={path="../../outside"}\n')
        with self.assertRaisesRegex(guard.Refused, "unowned path dependency"):
            guard.workspace(self.root)

    def test_commands_are_bounded_and_custom_layouts_are_refused(self):
        command = guard.validate_command(["cargo", "clippy", "--workspace", "--locked", "--", "-D", "warnings"])
        self.assertEqual(command.count("--locked"), 1)
        self.assertIn("-j2", command)
        self.assertEqual(command[-3:], ["--", "-D", "warnings"])
        for command in (["rm", "-rf", "/"], ["cargo", "test", "--target", "custom"], ["cargo", "build", "-j16"], ["cargo", "test", "--config", "custom"], ["cargo", "test", "--features"]):
            with self.assertRaises(guard.Refused):
                guard.validate_command(command)
        with self.assertRaisesRegex(guard.Refused, "wrappers"):
            guard.configuration(self.root, {"RUSTC_WRAPPER": "wrapper"})

    def test_configuration_is_content_bound_and_unknown_layout_config_is_refused(self):
        directory = self.root / ".cargo"
        directory.mkdir()
        config = directory / "config.toml"
        config.write_text('[build]\nrustflags=["-C", "debuginfo=1"]\n')
        before = guard.configuration(self.root, {"CARGO_HOME": str(self.base / "cargo-home")})
        config.write_text('[build]\nrustflags=["-C", "debuginfo=2"]\n')
        after = guard.configuration(self.root, {"CARGO_HOME": str(self.base / "cargo-home")})
        self.assertNotEqual(before, after)
        config.write_text('[build]\nbuild-dir="outside"\n')
        with self.assertRaisesRegex(guard.Refused, "layout"):
            guard.configuration(self.root, {"CARGO_HOME": str(self.base / "cargo-home")})

    def test_duplicate_json_keys_and_source_drift_are_visible(self):
        path = self.base / "duplicate.json"
        path.write_text('{"version":1,"version":2}\n')
        with self.assertRaisesRegex(guard.Refused, "duplicate"):
            guard.read_json(path)
        before = self.snapshot()
        (self.root / "consumer/src/new.rs").write_text("// newly admitted input\n")
        self.assertNotEqual(before, self.snapshot())

    def test_run_refuses_source_drift_and_retains_original_result_outputs_and_pending(self):
        with patch.object(guard, "target_path", return_value=self.target):
            guard.initialize(self.root, self.target)
        receipt = self.base / "drift-receipt"
        results = []
        def original(command, root, environment, directory, name, timeout):
            self.assertFalse(self.target.exists())
            (root / "api/src/lib.rs").write_text("pub fn value()->u32 { 2 }\n")
            result = {"command": command, "exit_code": 0}
            for output, body in (("stdout", b"retained original stdout\n"), ("stderr", b"retained original stderr\n")):
                path = directory / (name + "." + output)
                path.write_bytes(body)
                result[output] = {"path": str(path), "sha256": guard.digest(body), "bytes": len(body)}
            results.append(result)
            return result

        with patch.object(guard, "target_path", return_value=self.target), patch.object(guard.os, "sched_getaffinity", return_value={14, 15}), patch.object(guard, "pinned_toolchain", return_value=self.toolchain), patch.object(guard, "configuration", return_value={}), patch.object(guard, "original_process", side_effect=original):
            with self.assertRaisesRegex(guard.Refused, "source/configuration drift"):
                guard.run(self.root, self.target, ["cargo", "test", "--workspace"], receipt, 0, 10)
        report = guard.read_json(receipt / "receipt.json")
        self.assertFalse(report["accepted"])
        self.assertEqual(len(results), 1)
        self.assertEqual(report["commands"], results)
        self.assertNotEqual(report["source_before"], report["source_after"])
        marker = guard.read_json(self.target.parent / guard.MARKER)
        self.assertTrue(marker["pending"])
        self.assertIsNone(marker["snapshot"])
        for output, expected in (("stdout", b"retained original stdout\n"), ("stderr", b"retained original stderr\n")):
            recorded = report["commands"][0][output]
            self.assertEqual(Path(recorded["path"]).read_bytes(), expected)
            self.assertEqual(recorded["sha256"], guard.digest(expected))

    def test_invalid_sentinel_state_is_refused_before_cleanup(self):
        layout = {"api": "api"}
        marker = {"version": 2, "target": str(self.target), "uid": os.getuid(), "layout": layout, "pending": False, "snapshot": None}
        guard.validate_marker(marker, self.target, layout)
        for field, value in (("version", 1), ("uid", os.getuid() + 1), ("target", str(self.base)), ("pending", "false"), ("snapshot", {}), ("layout", {"unowned": "unowned"})):
            invalid = dict(marker, **{field: value})
            with self.assertRaises(guard.Refused):
                guard.validate_marker(invalid, self.target, layout)

    def test_fixture_requires_exact_source_owned_ids_statuses_and_executable(self):
        binary = self.target / "debug/deps/handoff_fixture-actual"
        binary.parent.mkdir(parents=True)
        binary.write_bytes(b"actual fixture executable")
        message = json.dumps({"reason": "compiler-artifact", "executable": str(binary), "profile": {"test": True}, "target": {"src_path": str(self.root / "api/src/lib.rs")}})
        body = message + "\n\nrunning 1 test\ntest new_only ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n"
        result = fixture.corpus(body, self.root, self.target, {"new_only": "ok"})
        self.assertEqual(result["executable"], str(binary))
        self.assertEqual(result["tests"], {"new_only": "ok"})
        for invalid in (body.replace("new_only", "old_only"), body.replace(" ... ok", " ... FAILED"), body.replace("test new_only ... ok", "test new_only ... ok\ntest new_only ... ok"), body.replace("running 1 test", "running 2 tests"), body.replace("1 passed", "0 passed"), body.replace(str(binary), str(self.base / "outside")), body.replace(str(self.root / "api/src/lib.rs"), str(self.root / "consumer/src/lib.rs")), message + "\n" + body):
            with self.assertRaises(fixture.guard.Refused):
                fixture.corpus(invalid, self.root, self.target, {"new_only": "ok"})

    def test_original_command_exit_and_both_output_hashes_are_preserved(self):
        directory = self.base / "original-command"
        directory.mkdir()
        command = [sys.executable, "-c", "import sys; print('original stdout'); print('original stderr', file=sys.stderr); sys.exit(7)"]
        result = guard.original_process(command, self.root, os.environ, directory, "original", 10)
        self.assertEqual(result["command"], command)
        self.assertEqual(result["exit_code"], 7)
        for name, expected in (("stdout", b"original stdout\n"), ("stderr", b"original stderr\n")):
            self.assertEqual(Path(result[name]["path"]).read_bytes(), expected)
            self.assertEqual(result[name]["sha256"], guard.digest(expected))

    def test_timed_out_original_is_reaped_and_its_output_is_retained(self):
        directory = self.base / "timed-out-command"
        directory.mkdir()
        command = [sys.executable, "-c", "import os,time; print(os.getpid(), flush=True); time.sleep(60)"]
        created = []
        original_spawn = guard.subprocess.Popen
        def retain_original(*args, **kwargs):
            child = original_spawn(*args, **kwargs)
            created.append(child)
            return child

        with patch.object(guard.subprocess, "Popen", side_effect=retain_original):
            with self.assertRaisesRegex(guard.Refused, "deadline"):
                guard.original_process(command, self.root, os.environ, directory, "original", 1)
        self.assertEqual(len(created), 1)
        self.assertEqual(created[0].returncode, -signal.SIGKILL)
        self.assertEqual(int((directory / "original.stdout").read_text().strip()), created[0].pid)

    def test_same_guarded_inputs_reuse_without_cleanup(self):
        commands = []

        def original(command, root, environment, directory, name, timeout):
            commands.append(command)
            self.assertEqual(command[:2], ["cargo", "test"])
            self.assertTrue(guard.read_json(self.target.parent / guard.MARKER)["pending"])
            with self.assertRaisesRegex(guard.Refused, "active lock"):
                with guard.exclusive(self.target.parent / guard.GUARD):
                    self.fail("original command lost its owner lock")
            self.target.mkdir(exist_ok=True)
            (self.target / "CACHEDIR.TAG").write_text("test double of Cargo's own cache tag\n")
            result = {"command": command, "exit_code": 0}
            for output in ("stdout", "stderr"):
                path = directory / (name + "." + output)
                body = (output + " original\n").encode()
                path.write_bytes(body)
                result[output] = {"path": str(path), "sha256": guard.digest(body), "bytes": len(body)}
            return result

        with patch.object(guard, "target_path", return_value=self.target), patch.object(guard.os, "sched_getaffinity", return_value={14, 15}), patch.object(guard, "pinned_toolchain", return_value=self.toolchain), patch.object(guard, "configuration", return_value={}), patch.object(guard, "original_process", side_effect=original):
            guard.initialize(self.root, self.target)
            for phase in ("first", "same-input"):
                guard.run(self.root, self.target, ["cargo", "test", "--workspace"], self.base / phase, 0, 10)
        first = guard.read_json(self.base / "first/receipt.json")
        second = guard.read_json(self.base / "same-input/receipt.json")
        self.assertEqual(len(commands), 2)
        self.assertEqual(commands[0], commands[1])
        self.assertTrue(first["pristine_bootstrap"])
        self.assertFalse(second["pristine_bootstrap"])
        self.assertEqual(first["invalidated"], [])
        self.assertEqual(second["invalidated"], [])
        self.assertEqual(first["source_before"], second["source_before"])
        for report in (first, second):
            self.assertTrue(report["accepted"])
            self.assertEqual(report["source_before"], report["source_after"])
            self.assertEqual(len(report["commands"]), 1)
            for output in ("stdout", "stderr"):
                recorded = report["commands"][0][output]
                self.assertEqual(guard.digest(Path(recorded["path"]).read_bytes()), recorded["sha256"])
        marker = guard.read_json(self.target.parent / guard.MARKER)
        self.assertFalse(marker["pending"])
        self.assertEqual(marker["snapshot"], second["source_after"])

    def test_a_b_a_content_reversion_invalidates_owned_dependents(self):
        commands = []

        def original(command, root, environment, directory, name, timeout):
            commands.append(command)
            self.assertTrue(guard.read_json(self.target.parent / guard.MARKER)["pending"])
            self.target.mkdir(exist_ok=True)
            (self.target / "CACHEDIR.TAG").write_text("test double of Cargo's own cache tag\n")
            retained = self.target / "independent-evidence"
            if retained.exists():
                self.assertEqual(retained.read_bytes(), b"unrelated owned package\n")
            else:
                retained.write_bytes(b"unrelated owned package\n")
            result = {"command": command, "exit_code": 0}
            for output in ("stdout", "stderr"):
                path = directory / (name + "." + output)
                body = (name + " " + output + "\n").encode()
                path.write_bytes(body)
                result[output] = {"path": str(path), "sha256": guard.digest(body), "bytes": len(body)}
            return result

        path = self.root / "api/src/lib.rs"
        old_timestamp = path.stat().st_mtime_ns - 3_600_000_000_000
        with patch.object(guard, "target_path", return_value=self.target), patch.object(guard.os, "sched_getaffinity", return_value={14, 15}), patch.object(guard, "pinned_toolchain", return_value=self.toolchain), patch.object(guard, "configuration", return_value={}), patch.object(guard, "original_process", side_effect=original):
            guard.initialize(self.root, self.target)
            for phase, value in (("a", 1), ("b", 2), ("return-a", 1)):
                path.write_text(f"pub fn value()->u32 {{ {value} }}\n")
                os.utime(path, ns=(old_timestamp, old_timestamp))
                guard.run(self.root, self.target, ["cargo", "test", "--workspace"], self.base / phase, 0, 10)
                self.assertEqual(path.stat().st_mtime_ns, old_timestamp)
        reports = [guard.read_json(self.base / phase / "receipt.json") for phase in ("a", "b", "return-a")]
        self.assertEqual([report["invalidated"] for report in reports], [[], ["api", "consumer"], ["api", "consumer"]])
        self.assertEqual(reports[0]["source_before"], reports[2]["source_before"])
        self.assertNotEqual(reports[0]["source_before"]["packages"]["api"], reports[1]["source_before"]["packages"]["api"])
        self.assertEqual([command[1] for command in commands], ["test", "clean", "clean", "test", "clean", "clean", "test"])
        for report in reports[1:]:
            for result in report["commands"][:2]:
                selected = [result["command"][index + 1] for index, argument in enumerate(result["command"]) if argument == "-p"]
                self.assertEqual(selected, ["path+" + (self.root / name).as_uri() + "#" + name for name in ("api", "consumer")])
            self.assertTrue(report["accepted"])
            self.assertEqual(report["source_before"], report["source_after"])
        self.assertEqual((self.target / "independent-evidence").read_bytes(), b"unrelated owned package\n")
        marker = guard.read_json(self.target.parent / guard.MARKER)
        self.assertFalse(marker["pending"])
        self.assertEqual(marker["snapshot"], reports[2]["source_after"])

    def test_failed_original_retains_pending_and_forces_all_owned_cleanup(self):
        commands = []
        originals = 0

        def original(command, root, environment, directory, name, timeout):
            nonlocal originals
            commands.append(command)
            self.assertTrue(guard.read_json(self.target.parent / guard.MARKER)["pending"])
            self.target.mkdir(exist_ok=True)
            (self.target / "CACHEDIR.TAG").write_text("test double of Cargo's own cache tag\n")
            if name == "cargo":
                originals += 1
            result = {"command": command, "exit_code": 7 if name == "cargo" and originals == 2 else 0}
            for output in ("stdout", "stderr"):
                path = directory / (name + "." + output)
                body = (name + " retained " + output + "\n").encode()
                path.write_bytes(body)
                result[output] = {"path": str(path), "sha256": guard.digest(body), "bytes": len(body)}
            return result

        with patch.object(guard, "target_path", return_value=self.target), patch.object(guard.os, "sched_getaffinity", return_value={14, 15}), patch.object(guard, "pinned_toolchain", return_value=self.toolchain), patch.object(guard, "configuration", return_value={}), patch.object(guard, "original_process", side_effect=original):
            guard.initialize(self.root, self.target)
            guard.run(self.root, self.target, ["cargo", "test", "--workspace"], self.base / "success", 0, 10)
            trusted = guard.read_json(self.target.parent / guard.MARKER)["snapshot"]
            with self.assertRaisesRegex(guard.Refused, "original Cargo command failed"):
                guard.run(self.root, self.target, ["cargo", "test", "--workspace"], self.base / "failed", 0, 10)
            marker = guard.read_json(self.target.parent / guard.MARKER)
            self.assertTrue(marker["pending"])
            self.assertEqual(marker["snapshot"], trusted)
            failed = guard.read_json(self.base / "failed/receipt.json")
            self.assertFalse(failed["accepted"])
            self.assertEqual(failed["invalidated"], [])
            self.assertEqual(len(failed["commands"]), 1)
            self.assertEqual(failed["commands"][0]["exit_code"], 7)
            for output in ("stdout", "stderr"):
                recorded = failed["commands"][0][output]
                body = ("cargo retained " + output + "\n").encode()
                self.assertEqual(Path(recorded["path"]).read_bytes(), body)
                self.assertEqual(recorded["sha256"], guard.digest(body))
            guard.run(self.root, self.target, ["cargo", "test", "--workspace"], self.base / "retry", 0, 10)
        retry = guard.read_json(self.base / "retry/receipt.json")
        self.assertEqual(retry["invalidated"], ["api", "consumer", "independent"])
        self.assertEqual(retry["source_before"], trusted)
        self.assertEqual([command[1] for command in commands], ["test", "test", "clean", "clean", "test"])
        for result in retry["commands"][:2]:
            selected = [result["command"][index + 1] for index, argument in enumerate(result["command"]) if argument == "-p"]
            self.assertEqual(selected, ["path+" + (self.root / name).as_uri() + "#" + name for name in ("api", "consumer", "independent")])
        self.assertTrue(retry["accepted"])
        marker = guard.read_json(self.target.parent / guard.MARKER)
        self.assertFalse(marker["pending"])
        self.assertEqual(marker["snapshot"], trusted)


if __name__ == "__main__":
    unittest.main()
