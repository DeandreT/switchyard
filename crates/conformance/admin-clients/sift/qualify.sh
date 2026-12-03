#!/usr/bin/env bash
# Run only after admission of the exact Switchyard revision and this command set.
set -euo pipefail

head=${1:?exact Switchyard head}
sift=${2:?absolute pinned Sift source repository}
lane=${3:?fresh absolute private build directory on Wayfarer}
mode=${4:-management}
source_pin=5ee62ada4ac8901d5756c73c551dd42243a07c32
case "$mode" in
    management)
        selector=client::switchyard_management_gate::actual_management_client
        server_selector=pinned_sift_management_uses_real_https_routes
        ;;
    rule-create)
        selector=client::switchyard_management_gate::actual_rule_create_media_type
        server_selector=pinned_sift_rule_create_checks_media_then_refuses_unsupported_xml
        ;;
    rule-list)
        selector=client::switchyard_management_gate::actual_rule_list
        server_selector=pinned_sift_rule_list_uses_existing_paged_profile
        ;;
    *) exit 2 ;;
esac
root=$(git rev-parse --show-toplevel)
fixture="$root/crates/conformance/admin-clients/sift"
manifest="$root/crates/conformance/atom-fixtures/manifest.json"

test "$(git rev-parse HEAD)" = "$head"
test -z "$(git status --porcelain)"
test "$(findmnt -n -o UUID --mountpoint /mnt/wayfarer)" = 52a77fc5-428e-4a65-b3f7-2b6aaffd53cc
case "$lane" in /mnt/wayfarer/build/switchyard/sift-management-gate/*) ;; *) exit 2 ;; esac
test "$(realpath -m -- "$lane")" = "$lane"
test ! -e "$lane"
test "${sift:0:1}" = /
test "$(git -C "$sift" rev-parse "$source_pin^{commit}")" = "$source_pin"
test "$(jq -er '.sources["sift-research"].commit' "$manifest")" = "$source_pin"
mkdir -p "$lane"
receipt="$lane/qualification.log"

perform() {
    set -euo pipefail
    printf 'mode=%s\nswitchyard=%s\nsift=%s\nsift_tree=%s\n' "$mode" "$head" "$source_pin" \
        "$(git -C "$sift" rev-parse "$source_pin^{tree}")"
    date --utc +started=%FT%T.%NZ
    mkdir "$lane/source" "$lane/fixtures"
    git -C "$sift" archive "$source_pin" | tar -x -C "$lane/source"
    local path expected source_hashes
    source_hashes=$(jq -er '.sources["sift-research"].files_sha256
        | select(length == 5) | to_entries[] | [.key, .value] | @tsv' "$manifest")
    while IFS=$'\t' read -r path expected; do
        printf '%s  %s\n' "$expected" "$lane/source/$path" | sha256sum -c -
    done <<< "$source_hashes"
    local client="$lane/source/crates/mgmt/src/client.rs"
    local child="$lane/source/crates/mgmt/src/switchyard_management_gate.rs"
    test ! -e "$child"
    cp -- "$fixture/management_gate.rs" "$child"
    python3 -I -B - "$client" <<'PY'
from pathlib import Path
import sys

path = Path(sys.argv[1])
original = path.read_bytes()
line = b"        let status = response.status();\n"
if original.count(line) != 1:
    raise SystemExit("pinned Sift response observation point changed")
hook = b"        #[cfg(test)]\n        switchyard_management_gate::observe_response(&response);\n"
path.write_bytes(original.replace(line, line + hook))
PY
    printf '\n#[cfg(test)]\n#[path = "switchyard_management_gate.rs"]\nmod switchyard_management_gate;\n' >> "$client"
    local diff_status=0
    git -C "$sift" show "$source_pin:crates/mgmt/src/client.rs" |
        diff -u --label pinned/client.rs - --label fixture/client.rs "$client" \
        > "$lane/sift-client-source.diff" || diff_status=$?
    test "$diff_status" = 1
    sha256sum "$client" "$child" "$lane/source/Cargo.lock"

    local status=0
    printf '%s\n' 'gate=sift-build timeout=12m jobs=2 offline=true toolchain=1.97.1'
    rustc +1.97.1 --version --verbose
    (
        cd -- "$lane/source"
        timeout --kill-after=20s 12m cargo +1.97.1 test --locked --offline -j2 \
            --target-dir "$lane/sift-target" --config profile.dev.debug=0 \
            -p sift-mgmt --lib --no-run --message-format=json
    ) > "$lane/sift-artifacts.jsonl" 2> "$lane/sift-build.stderr" || status=$?
    printf 'gate=sift-build exit=%s\n' "$status"
    test "$status" = 0 || exit "$status"
    local binary
    binary=$(jq -ser '[.[] | select(.reason == "compiler-artifact" and .target.name == "sift_mgmt"
        and .profile.test and .executable != null) | .executable]
        | if length == 1 then .[0] else error("expected one sift-mgmt test executable") end' \
        "$lane/sift-artifacts.jsonl")
    test "$binary" = "$(realpath -- "$binary")"
    case "$binary" in "$lane"/sift-target/debug/deps/*) ;; *) exit 2 ;; esac
    local hash runner
    hash=$(sha256sum "$binary" | cut -d ' ' -f1)
    printf '%s  %s\n' "$hash" "$binary" > "$lane/sift-executable.sha256"
    printf 'sift_binary=%s\nsift_sha256=%s\nsift_selector=%s\n' "$binary" "$hash" "$selector"
    runner=$(jq -nc --arg scratch "$lane/fixtures" '["env",("TMPDIR=" + $scratch)]')
    local switchyard_toolchain
    switchyard_toolchain=$(sed -n 's/^channel = "\([^"]*\)"$/\1/p' "$root/rust-toolchain.toml")
    test -n "$switchyard_toolchain"
    printf 'gate=switchyard-sift-https timeout=16m jobs=2 child=40s toolchain=%s\n' "$switchyard_toolchain"
    rustc "+$switchyard_toolchain" --version --verbose
    SWITCHYARD_SIFT_BINARY="$binary" SWITCHYARD_SIFT_BINARY_SHA256="$hash" \
        timeout --kill-after=20s 16m cargo "+$switchyard_toolchain" test --locked --offline -j2 \
        --target-dir "$lane/switchyard-target" --config profile.dev.debug=0 \
        --config "target.x86_64-unknown-linux-gnu.runner=$runner" \
        -p server --test atom_sift -- "$server_selector" \
        --exact --ignored --nocapture > "$lane/sift-https.log" 2>&1 || status=$?
    printf 'gate=switchyard-sift-https exit=%s\n' "$status"
    test "$status" = 0 || exit "$status"
    # The exact selector must run once. With --nocapture, libtest may print
    # evidence between the test's name and its progress result.
    grep -F 'test result: ok. 1 passed; 0 failed;' "$lane/sift-https.log"
    test "$(grep -c 'SWITCHYARD_SIFT_CUSTODY {' "$lane/sift-https.log")" = 1
    sha256sum -c "$lane/sift-executable.sha256"
    test "$(git rev-parse HEAD)" = "$head"
    test -z "$(git status --porcelain)"
}

set +e
(perform) 2>&1 | tee "$receipt"
status=$?
printf 'exit=%s finished=%s\n' "$status" "$(date --utc +%FT%T.%NZ)" | tee -a "$receipt"
exit "$status"
