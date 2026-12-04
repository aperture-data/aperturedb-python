"""Offline privacy and actual-image provenance controls for CI receipts."""
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location(
    "record_modern_stack", Path(__file__).with_name("record_modern_stack.py"))
receipt = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(receipt)
GUARD_SPEC = importlib.util.spec_from_file_location(
    "qualified_modern_stack", Path(__file__).with_name("require_modern_stack.py"))
qualified = importlib.util.module_from_spec(GUARD_SPEC)
GUARD_SPEC.loader.exec_module(qualified)
CONTAINER = "a" * 64
IMAGE = "sha256:" + "b" * 64
REFERENCE = receipt.REPOSITORY + "@sha256:" + "c" * 64
RELEASE = {"version": "1.0.0", "branch": "main", "commit": "d" * 40}


class ModernStackReceipt(unittest.TestCase):
    def test_only_official_database_references_are_retained(self):
        metadata = {"id": IMAGE, "repo_digests": [
            "docker.io/" + REFERENCE, "private.example/SECRET@sha256:" + "9" * 64]}
        replies = [CONTAINER, IMAGE, json.dumps(metadata), json.dumps(RELEASE)]
        with patch.object(receipt, "read", side_effect=replies):
            result = receipt.collect("sdk_gate")
        self.assertEqual(result["official_database_repo_digests"], [REFERENCE])
        self.assertNotIn("SECRET", json.dumps(result))

    def test_private_release_fields_cannot_replace_a_failed_receipt_with_success(self):
        metadata = {"id": IMAGE, "repo_digests": [REFERENCE]}
        replies = [CONTAINER, IMAGE, json.dumps(
            metadata), json.dumps({**RELEASE, "private": "SECRET"})]
        with tempfile.TemporaryDirectory() as temporary, patch.object(receipt, "read", side_effect=replies):
            output = Path(temporary) / "identity.json"
            output.write_text('{"state":"passed","release":"stale"}')
            self.assertEqual(receipt.record("sdk_gate", output), 1)
            result = output.read_text()
            self.assertEqual(json.loads(result)["state"], "failed")
            self.assertNotIn("SECRET", result)
            self.assertNotIn("stale", result)

    def test_docker_failure_output_and_overlong_data_are_not_retained(self):
        for result in (subprocess.CompletedProcess([], 1, b"SECRET", b"PRIVATE_TOKEN"),
                       subprocess.CompletedProcess([], 0, b"x" * 4097, b"PRIVATE_TOKEN")):
            with patch.object(receipt.subprocess, "run", return_value=result):
                with self.assertRaises(receipt.IdentityError) as error:
                    receipt.read(["docker", "container", "ls"])
                self.assertEqual(str(error.exception), "docker_read_failed")


class QualifiedStackReceipt(unittest.TestCase):
    def identity(self):
        return {"schema_version": 2, "state": "passed", "service": "aperturedb",
                "image_id": IMAGE, "official_database_repo_digests": [REFERENCE],
                "release": RELEASE.copy()}

    def check(self, value, expected_branch=None):
        with patch.object(qualified, "read", side_effect=[IMAGE, json.dumps(RELEASE)]):
            qualified.validate(
                value, REFERENCE, expected_branch=expected_branch)

    def test_release_requires_main_branch_of_compose_selected_image(self):
        self.check(self.identity(), expected_branch="main")
        with patch.dict(RELEASE, branch="develop"):
            self.check(self.identity())
            with self.assertRaisesRegex(ValueError, "unexpected_server_branch"):
                self.check(self.identity(), expected_branch="main")

    def test_wrong_official_root_unknown_image_or_standalone_fails(self):
        for change in ({"image_id": "sha256:" + "9" * 64},
                       {"official_database_repo_digests": [
                           "aperturedata/aperturedb@sha256:" + "9" * 64]},
                       {"official_database_repo_digests": ["aperturedata/aperturedb-standalone@sha256:" + "9" * 64]}):
            with self.assertRaises(ValueError):
                self.check(self.identity() | change)

    def test_incomplete_legacy_or_extra_private_shape_cannot_qualify(self):
        for value in ({"schema_version": 2, "state": "not_run", "service": "aperturedb"},
                      self.identity() | {"schema_version": 1}, self.identity() | {"Env": ["SECRET"]}):
            with self.assertRaises(ValueError):
                self.check(value)
        with patch.dict(RELEASE, version="0.20.0"), self.assertRaises(ValueError):
            self.check(self.identity())

    def test_actual_launcher_scopes_pin_and_rejects_stale_before_client_run(self):
        source = Path(__file__).resolve().parent
        for stale in (False, True):
            with self.subTest(stale=stale), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                scripts, binaries = root / "test", root / "bin"
                scripts.mkdir()
                binaries.mkdir()
                for name in ("run_compatibility_container.sh", "record_modern_stack.py", "require_modern_stack.py"):
                    shutil.copyfile(source / name, scripts / name)
                trace = root / "trace.jsonl"
                common = "import json,os,sys\nfrom pathlib import Path\n"
                (scripts / "stack.sh").write_text("#!/usr/bin/env python3\n" + common +
                                                  "if sys.argv[1]=='image': print(" + repr(
                                                      "docker.io/aperturedata/aperturedb:test@" + REFERENCE.split("@")[1]) + ")\n"
                                                  "with Path(os.environ['TRACE_PATH']).open('a') as stream:\n"
                                                  " stream.write(json.dumps({'kind':'stack','action':sys.argv[1],"
                                                  "'image':os.environ.get('APERTUREDB_IMAGE'),'ssl':os.environ.get('LNZ_FORCE_SSL')})+'\\n')\n")
                (scripts / "stack.sh").chmod(0o755)
                release = self.identity()["release"]
                if stale:
                    release["commit"] = "7a40" + "0" * 36
                docker = ("#!/usr/bin/env python3\n" + common + "args=sys.argv[1:]\n" +
                          "if args[:2]==['container','ls']: print('a'*64)\n" +
                          "elif args[:2]==['container','inspect']: print(" + repr(IMAGE) + ")\n" +
                          "elif args[:2]==['image','inspect'] and args[-1]==" + repr(REFERENCE) + ": print(" + repr(IMAGE) + ")\n" +
                          "elif args[0]=='run' and '--read-only' in args: print(" + repr(json.dumps(RELEASE)) + ")\n" +
                          "elif args[:2]==['image','inspect']: print(" + repr(json.dumps({
                              "id": IMAGE, "repo_digests": [REFERENCE]})) + ")\n" +
                          "elif args[0]=='exec': print(" + repr(json.dumps(release)) + ")\n" +
                          "elif args[0]=='run':\n with Path(os.environ['TRACE_PATH']).open('a') as stream:\n" +
                          "  stream.write(json.dumps({'kind':'client','image':os.environ.get('APERTUREDB_IMAGE'),'ssl':os.environ.get('LNZ_FORCE_SSL')})+'\\n')\n" +
                          "else: raise SystemExit(2)\n")
                (binaries / "docker").write_text(docker)
                (binaries / "docker").chmod(0o755)
                env = os.environ | {"PATH": str(binaries) + os.pathsep + os.environ["PATH"],
                                    "TRACE_PATH": str(trace), "RUNNER_NAME": "unit_guard",
                                    "ADB_COMPOSE": "qualified-compose.yml",
                                    "APERTUREDB_IMAGE": "legacy-must-remain-unchanged", "LNZ_FORCE_SSL": "legacy-mode-unchanged"}
                result = subprocess.run(["bash", str(scripts / "run_compatibility_container.sh")],
                                        env=env, capture_output=True, timeout=30)
                rows = [json.loads(line)
                        for line in trace.read_text().splitlines()]
                self.assertEqual(
                    [row["action"] for row in rows if row["kind"] == "stack"], ["image", "up", "down"])
                self.assertIsNone(rows[0]["image"])
                self.assertTrue(all(
                    row["image"] == REFERENCE and row["ssl"] == "true" for row in rows[1:] if row["kind"] == "stack"))
                clients = [row for row in rows if row["kind"] == "client"]
                if stale:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(clients, [])
                else:
                    self.assertEqual(result.returncode, 0)
                    self.assertEqual(
                        clients, [{"kind": "client", "image": "legacy-must-remain-unchanged", "ssl": "legacy-mode-unchanged"}])


if __name__ == "__main__":
    unittest.main(verbosity=2)
