from io import BytesIO
from pathlib import Path
import tarfile
import tempfile
import unittest
from urllib.parse import parse_qs, urlparse

from attach_release import attach
from package_release import TARGET, digest

REPO = "owner/project"
RELEASE_ID = "42"
TAG = "v0.1.0-alpha.1"
COMMIT = "a" * 40
ANNOTATION = "b" * 40
ANNOTATION_ENDPOINT = f"repos/{REPO}/git/tags/{ANNOTATION}"


class ReleaseFixture:
    def __init__(self):
        self.release = {"id": 42, "tag_name": TAG, "draft": True, "prerelease": True, "immutable": False}
        self.commit = COMMIT
        self.assets = []
        self.uploads = []

    def api(self, *args):
        match args:
            case ("repos/owner/project/releases/42",):
                return self.release
            case ("repos/owner/project/git/ref/tags/v0.1.0-alpha.1",):
                return {"object": {"type": "tag", "sha": ANNOTATION}}
            case (endpoint,) if endpoint == ANNOTATION_ENDPOINT:
                return {"object": {"type": "commit", "sha": self.commit}}
            case ("--paginate", "--slurp", "repos/owner/project/releases/42/assets?per_page=100"):
                return [list(self.assets)]
            case ("--method", "POST", "--header", content_type, "--input", path, endpoint):
                url = urlparse(endpoint)
                assert url.scheme == "https" and url.netloc == "uploads.github.com"
                assert url.path == "/repos/owner/project/releases/42/assets"
                file = Path(path)
                name = file.name
                assert parse_qs(url.query) == {"name": [name]}
                assert content_type == ("Content-Type: application/gzip" if name.endswith(".gz") else
                                        "Content-Type: text/plain")
                assert all(item["name"] != name for item in self.assets)
                asset = {"name": name, "state": "uploaded", "digest": f"sha256:{digest(file)}"}
                self.uploads.append(name)
                self.assets.append(asset)
                return asset
            case _:
                raise AssertionError(args)


class AttachmentTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        name = f"switchyard-{TAG}-{TARGET}"
        self.archive = self.directory / f"{name}.tar.gz"
        body = f"Version: {TAG}\nCommit: {COMMIT}\nTarget: {TARGET}\n".encode()
        with tarfile.open(self.archive, "w:gz") as tar:
            info = tarfile.TarInfo(f"{name}/BUILD-INFO.txt")
            info.size = len(body)
            tar.addfile(info, BytesIO(body))
        self.sha = digest(self.archive)
        self.sums = self.directory / "SHA256SUMS"
        self.sums.write_text(f"{self.sha}  {self.archive.name}\n")
        self.fixture = ReleaseFixture()

    def attach(self):
        attach(self.fixture.api, REPO, RELEASE_ID, TAG, COMMIT, self.sha, self.directory)

    def test_attaches_to_selected_draft_then_reruns_without_writes(self):
        self.attach()
        self.assertEqual(self.fixture.uploads, [self.archive.name, self.sums.name])
        self.fixture.uploads.clear()
        self.attach()
        self.assertEqual(self.fixture.uploads, [])

    def test_matching_partial_upload_only_adds_missing_asset(self):
        self.fixture.assets.append({"name": self.archive.name, "state": "uploaded",
                                    "digest": f"sha256:{self.sha}"})
        self.attach()
        self.assertEqual(self.fixture.uploads, [self.sums.name])

    def test_conflict_is_detected_before_either_upload(self):
        self.fixture.assets.append({"name": self.sums.name, "state": "uploaded",
                                    "digest": f"sha256:{'c' * 64}"})
        with self.assertRaisesRegex(SystemExit, "refusing replacement"):
            self.attach()
        self.assertEqual(self.fixture.uploads, [])

    def test_wrong_release_or_published_release_is_refused(self):
        for field, wrong in (("id", 43), ("tag_name", "v0.1.0-alpha.2"), ("draft", False)):
            with self.subTest(field=field):
                original = self.fixture.release[field]
                self.fixture.release[field] = wrong
                with self.assertRaisesRegex(SystemExit, "editable draft for the exact tag"):
                    self.attach()
                self.fixture.release[field] = original
        self.assertEqual(self.fixture.uploads, [])

    def test_moved_tag_is_refused(self):
        self.fixture.commit = "c" * 40
        with self.assertRaisesRegex(SystemExit, "no longer resolves"):
            self.attach()
        self.assertEqual(self.fixture.uploads, [])

    def test_wrong_verified_digest_or_filename_is_refused(self):
        self.sums.write_text(f"{self.sha}  another-archive.tar.gz\n")
        with self.assertRaisesRegex(SystemExit, "differs from the verified package"):
            self.attach()
        self.assertEqual(self.fixture.uploads, [])


if __name__ == "__main__":
    unittest.main()
