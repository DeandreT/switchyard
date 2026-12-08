"""Attach one verified Linux package to a selected existing GitHub draft."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import tarfile
from urllib.parse import urlencode

from package_release import TAG, TARGET, digest, require

SHA = r"[0-9a-f]{40}"
SHA256 = r"[0-9a-f]{64}"


def assets(directory, tag, commit, verified_sha):
    name = f"switchyard-{tag}-{TARGET}"
    archive = directory / f"{name}.tar.gz"
    sums = directory / "SHA256SUMS"
    require(set(directory.iterdir()) == {archive, sums}, "Unexpected files in the verified artifact")
    require(all(path.is_file() and not path.is_symlink() for path in (archive, sums)),
            "Expected regular asset files")
    require(sums.read_bytes() == f"{verified_sha}  {archive.name}\n".encode()
            and digest(archive) == verified_sha, "Archive or checksum differs from the verified package")
    with tarfile.open(archive, "r:gz") as tar:
        member = tar.getmember(f"{name}/BUILD-INFO.txt")
        require(member.isfile() and member.size <= 4096, "Invalid package identity")
        with tar.extractfile(member) as stream:
            info = stream.read().decode().splitlines()
    for field, value in (("Version", tag), ("Commit", commit), ("Target", TARGET)):
        require([line for line in info if line.startswith(f"{field}: ")] == [f"{field}: {value}"],
                f"Archive has unexpected {field}")
    return archive, sums


def github(*arguments):
    return json.loads(subprocess.check_output(["gh", "api", *arguments], timeout=90))


def peeled_commit(api, repo, tag):
    obj = api(f"repos/{repo}/git/ref/tags/{tag}")["object"]
    for _ in range(8):
        sha = obj["sha"]
        require(re.fullmatch(SHA, sha), "Invalid Git object ID")
        if obj["type"] == "commit":
            return sha
        require(obj["type"] == "tag", "Tag does not resolve to a commit")
        obj = api(f"repos/{repo}/git/tags/{sha}")["object"]
    raise SystemExit("Tag nesting exceeds the supported bound")


def attach(api, repo, release_id, tag, commit, verified_sha, directory):
    require(re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo), "Invalid repository")
    require(re.fullmatch(r"[1-9][0-9]*", release_id), "Select an existing numeric Release ID")
    require(re.fullmatch(TAG, tag), "Select an existing version tag")
    require(re.fullmatch(SHA, commit) and re.fullmatch(SHA256, verified_sha), "Invalid verified build identity")
    payloads = assets(directory, tag, commit, verified_sha)
    expected = {path.name: f"sha256:{digest(path)}" for path in payloads}
    release = f"repos/{repo}/releases/{release_id}"

    def matching_assets():
        info = api(release)
        require(str(info["id"]) == release_id and info["tag_name"] == tag
                and info["draft"] is True and not info.get("immutable"),
                "Selected Release must be an editable draft for the exact tag")
        require(peeled_commit(api, repo, tag) == commit, "Release tag no longer resolves to the verified commit")
        pages = api("--paginate", "--slurp", f"{release}/assets?per_page=100")
        found = set()
        for page in pages:
            for asset in page:
                name = asset["name"]
                if name in expected:
                    require(name not in found and asset["state"] == "uploaded" and asset.get("digest") == expected[name],
                            f"Existing asset {name} differs or has no verified digest; refusing replacement")
                    found.add(name)
        return found

    present = matching_assets()  # Check for conflicts on both names before any write.
    for path in payloads:
        if path.name in present:
            print(f"Already attached and identical: {path.name}", flush=True)
            continue
        query = urlencode({"name": path.name})
        content_type = "application/gzip" if path.suffix == ".gz" else "text/plain"
        item = api("--method", "POST", "--header", f"Content-Type: {content_type}", "--input", str(path),
                   f"https://uploads.github.com/{release}/assets?{query}")
        require(item["name"] == path.name and item["state"] == "uploaded"
                and item.get("digest") == expected[path.name], f"Upload receipt does not match {path.name}")
        print(f"Attached: {path.name} ({item['digest']})", flush=True)
        present = matching_assets()  # Recheck the draft and tag before another write.
        require(path.name in present, f"Uploaded asset missing from readback: {path.name}")
    require(present == expected.keys(), "Release does not contain both verified assets")
    print(f"Verified both attachments on draft Release {release_id}; it was not published.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--release-id", required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--verified-sha256", required=True)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    attach(github, args.repo, args.release_id, args.tag, args.commit,
           args.verified_sha256, args.directory.resolve())


if __name__ == "__main__":
    main()
