"""Cross-platform durable identities and native POSIX mutation boundaries."""
import copy
import os
from pathlib import Path
import tempfile
import unittest

from nginx_qa.managed_import import _normalized_path
from nginx_qa.sprint_types import (
    managed_activation_invariant_issues,
    managed_path_is_within,
    managed_paths_overlap,
    managed_runtime_config_invariant_issues,
    posix_absolute_path_key,
)
from nginx_qa.workspace_manager import ManagedWorkspaceManager, WorkspaceError
from tests.test_sprint_type_contract import (
    TIMESTAMP,
    active_runtime_fixture,
    process_fixture,
    runtime_config_fixture,
)
from tools import run_psc_qualification


def _posix_fixture(item):
    if isinstance(item, dict):
        return {key: _posix_fixture(value) for key, value in item.items()}
    if isinstance(item, list):
        return [_posix_fixture(value) for value in item]
    if isinstance(item, str):
        for source, target in (
            ("D:/nginx-qa-staging", "/var/lib/nginx-qa-staging"),
            ("D:/nginx-qa", "/srv/nginx-qa"),
            ("C:/Python/python.exe", "/usr/bin/python3"),
        ):
            if item == source or item.startswith(source + "/"):
                return target + item[len(source):]
    return item


class ManagedPosixPathTests(unittest.TestCase):
    def test_posix_identity_is_exact_and_component_bounded(self):
        self.assertEqual(posix_absolute_path_key("/srv/Managed"), "/srv/Managed")
        self.assertTrue(managed_path_is_within("/srv/Managed/child", "/srv/Managed"))
        self.assertTrue(managed_path_is_within("/srv", "/"))
        self.assertFalse(managed_path_is_within("/srv/managed/child", "/srv/Managed"))
        self.assertFalse(managed_paths_overlap("/srv/live", "/srv/live-copy"))
        self.assertFalse(managed_paths_overlap("C:/srv/live", "/srv/live"))
        for invalid in (
            "", "relative", "//srv/live", "/srv//live", "/srv/live/",
            "/srv/../live", "/srv/./live", "/srv\\live", "/srv/\0live",
        ):
            with self.subTest(invalid=invalid):
                self.assertIsNone(posix_absolute_path_key(invalid))

    def test_persisted_config_preserves_flavor_and_checks_boundaries(self):
        config = _posix_fixture(runtime_config_fixture())
        self.assertEqual(managed_runtime_config_invariant_issues(config), ())
        for field, invalid, code in (
            ("service_root", "D:/other", "RUNTIME_CONFIG_PATH_INVALID"),
            ("service_root", "/var/lib/nginx-qa-staging/managed/nested",
             "RUNTIME_CONFIG_PATH_CONFLICT"),
            ("log_root", "/srv/nginx-qa/logs",
             "RUNTIME_CONFIG_PROTECTED_ROOT_CONFLICT"),
            ("log_root", "/var/lib/nginx-qa-staging/runtime/Logs",
             "RUNTIME_CONFIG_DERIVED_ROOT_MISMATCH"),
        ):
            with self.subTest(field=field, invalid=invalid):
                changed = {**config, field: invalid}
                self.assertIn(code, managed_runtime_config_invariant_issues(changed))

    def test_posix_activation_binds_mirror_workspace_and_process(self):
        state = active_runtime_fixture(include_process_definition=True)
        state["schema_version"] = 2
        process = process_fixture()
        process.update(restart_policy="never", max_restart_attempts=0)
        state["processes"] = [process]
        state["port_leases"] = [{
            "lease_id": "port-lease-1", "instance_id": "umse-staging",
            "network_namespace_id": "host", "assignment_id": "assignment-1",
            "process_id": None, "host": "127.0.0.1", "port": 18100,
            "status": "reserved", "bind_verified": False,
            "acquired_at": TIMESTAMP, "released_at": None,
        }]
        state = _posix_fixture(state)
        self.assertEqual(managed_activation_invariant_issues(state), ())
        for invalid in ("C:/Python/python.exe", "/srv/nginx-qa/python"):
            changed = copy.deepcopy(state)
            changed["processes"][0]["executable_path"] = invalid
            self.assertIn("PROCESS_PATH_CONFIGURATION_MISMATCH",
                          managed_activation_invariant_issues(changed))
        changed = copy.deepcopy(state)
        changed["workspaces"][0]["expected_root"] += "-other"
        self.assertTrue(managed_activation_invariant_issues(changed))

    @unittest.skipIf(os.name == "nt", "native POSIX symlink and path checks")
    def test_native_aliases_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            real = base / "real"
            real.mkdir()
            alias = base / "alias"
            alias.symlink_to(real, target_is_directory=True)
            self.assertEqual(_normalized_path(str(real)), str(real))
            with self.assertRaises(ValueError):
                _normalized_path(str(alias))
            for invalid in (str(alias), str(base) + "/../other",
                            str(base) + "//other"):
                with self.subTest(invalid=invalid):
                    with self.assertRaises(WorkspaceError):
                        ManagedWorkspaceManager._canonical_configured_root(invalid)
            with self.assertRaises(run_psc_qualification.QualificationError) as exc:
                run_psc_qualification._write_immutable(alias / "result.json", b"test")
            self.assertEqual(exc.exception.code, "PSC_QUALIFICATION_PATH_REDIRECTED")
            self.assertFalse((real / "result.json").exists())


if __name__ == "__main__":
    unittest.main()
