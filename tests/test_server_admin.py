"""Offline safety tests; real DB/container qualification is separately in CI."""
import json
import os
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
import uuid


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux container entrypoint")
class ServerAdminTests(unittest.TestCase):
    def setUp(self):
        import server_admin as admin
        self.admin = admin
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.data = self.root / "source"
        self.data.mkdir()
        (self.data / "legacy").mkdir()
        (self.data / "prompts").mkdir()
        self.dump = self.data / "registry.dump"
        self.dump.write_bytes(b"fake dump for archive validation")
        self.marker = {"format": admin.FORMAT, "schema": admin.SCHEMA, "authority_id": str(uuid.uuid4())}
        admin.marker_path(self.data).write_text(json.dumps(self.marker))
        (self.data / "legacy" / "port_git_map.json").write_text('{"projects":{}}')
        manifest = {
            "version": admin.BACKUP_VERSION, "schema": admin.SCHEMA,
            "authority_id": self.marker["authority_id"], "sources": "[]", "runtime_sources": "[]",
            "files": {**admin.state_inventory(self.data), "registry.dump": admin.fingerprint(self.dump)},
        }
        (self.data / "manifest.json").write_text(json.dumps(manifest))
        self.archive = self.root / "test.tar.gz"
        self.destination = self.root / "extracted"
        self.destination.mkdir()

    def pack(self, add=None):
        with tarfile.open(self.archive, "w:gz") as tar:
            for name in ("manifest.json", "registry.dump", "legacy", "prompts"):
                tar.add(self.data / name, arcname=name)
            if add is not None:
                tar.addfile(add)

    def test_valid_archive(self):
        self.pack()
        manifest, marker = self.admin.extract_verified(self.archive, self.destination)
        self.assertEqual(marker, self.marker)
        self.assertEqual(manifest["authority_id"], self.marker["authority_id"])

    def test_corrupt_dump_refused(self):
        self.dump.write_bytes(b"changed")
        self.pack()
        with self.assertRaisesRegex(RuntimeError, "checksum"):
            self.admin.extract_verified(self.archive, self.destination)

    def test_traversal_refused(self):
        self.pack(tarfile.TarInfo("../outside"))
        with self.assertRaisesRegex(RuntimeError, "Unsafe"):
            self.admin.extract_verified(self.archive, self.destination)
        self.assertFalse((self.root / "outside").exists())

    def test_duplicate_member_refused(self):
        self.pack(tarfile.TarInfo("manifest.json"))
        with self.assertRaisesRegex(RuntimeError, "Unsafe"):
            self.admin.extract_verified(self.archive, self.destination)

    def test_archive_symlink_refused(self):
        link = tarfile.TarInfo("legacy/link")
        link.type = tarfile.SYMTYPE
        link.linkname = "/etc/passwd"
        self.pack(link)
        with self.assertRaisesRegex(RuntimeError, "Unsafe"):
            self.admin.extract_verified(self.archive, self.destination)

    def test_copy_symlink_refused(self):
        (self.data / "legacy" / "alias").symlink_to(self.dump)
        with self.assertRaises(RuntimeError):
            self.admin.copy_tree(self.data / "legacy", self.destination / "legacy")

    def test_existing_state_refused_before_db_connection(self):
        with self.assertRaisesRegex(RuntimeError, "Nonempty"):
            self.admin.require_empty(self.data)

    def test_shared_lock_blocks_offline_operations(self):
        with self.admin.operation_lock(self.root, exclusive=False):
            with self.admin.operation_lock(self.root, exclusive=False):
                with self.assertRaisesRegex(RuntimeError, "stop all app replicas"):
                    with self.admin.operation_lock(self.root, exclusive=True):
                        self.fail("offline lock entered while a writer is alive")
        with self.admin.operation_lock(self.root, exclusive=True):
            pass

    def test_compound_dispatch_does_not_wait_on_redis_under_lock(self):
        from types import SimpleNamespace
        from unittest.mock import patch
        from nginx_qa.runtime_sqlite import RuntimeStore
        from nginx_qa.transactional_registry import _registry_atomic

        store = RuntimeStore(SimpleNamespace(authority_id="fake"))
        with patch.object(store, "_take_event_once", return_value=None), \
             patch.object(_registry_atomic, "connection", ("active", object()), create=True), \
             patch.dict(os.environ, {"NGINX_QA_REDIS_URL": "redis://unused",
                                    "NGINX_QA_REDIS_WAIT_SECONDS": "1"}), \
             patch("nginx_qa.redis_wakeup.wait_hint_sync", side_effect=AssertionError("network under lock")):
            self.assertIsNone(store.take_event(("work",), {}, lambda *_: None))

    def test_backup_name_cannot_escape_volume(self):
        for name in ("../x", "/x", "", "..", "a/b"):
            with self.assertRaises(ValueError):
                self.admin.backup_path(name)


if __name__ == "__main__":
    unittest.main()
