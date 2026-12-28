"""Git-history tests with real objects, including deleted credentials."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

from nginx_qa.managed_git_safety import SecretPolicy, scan_history


class SecretPolicyTests(unittest.TestCase):
    def test_deleted_credentials_entropy_and_redacted_custom_allowlist(self):
        with tempfile.TemporaryDirectory() as name:
            repo = Path(name)
            def git(*args):
                return subprocess.check_output(["git", "-C", name, *args], stderr=subprocess.DEVNULL).decode().strip()
            git("init", "--initial-branch=main")
            git("config", "user.name", "Safety Fixture")
            git("config", "user.email", "fixture@example.invalid")
            custom = "INTERNAL-TEST-credential-481"
            entropy = "h3FzQ9L4uNg6o2T1Jv7xK8mP5bRd0yWc"
            # Synthetic values deliberately match recognizable formats.
            samples = [
                "DATABASE_URL=postgresql://fixture:dummy-password@localhost/db",
                "export SERVICE_PASSWORD=synthetic-password",
                "-----BEGIN OPENSSH PRIVATE KEY-----",
                "glpat-" + "a" * 24,
                entropy,
                custom,
                "seq." + "A" * 43,
                "v3cap." + "B" * 43,
            ]
            path = repo / ".env"
            path.write_text("\n".join(samples), encoding="utf-8")
            git("add", ".env")
            git("commit", "-m", "synthetic negative test")
            git("rm", ".env")
            git("commit", "-m", "remove negative test")
            policy = SecretPolicy({"rules": {"custom-internal": "INTERNAL-TEST-credential-[0-9]+"}})
            report = scan_history(repo, "--all", policy=policy)
            self.assertFalse(report["clean"])
            names = {x["rule"] for x in report["findings"]}
            self.assertTrue({"connection-url", "env-credential", "private-key", "gitlab-token",
                             "high-entropy", "custom-internal", "managed-sequence-token"} <= names, names)
            for value in samples:
                self.assertNotIn(value, json.dumps(report))
            allow = SecretPolicy({"rules": {"custom-internal": "INTERNAL-TEST-credential-[0-9]+"},
                                  "allowlist": [{"rule": "custom-internal",
                                                 "match_sha256": hashlib.sha256(custom.encode()).hexdigest(),
                                                 "reason": "non-secret fixture"}]})
            other = scan_history(repo, "--all", policy=allow)
            self.assertFalse(other["clean"])
            self.assertNotIn("custom-internal", {x["rule"] for x in other["findings"]})
            self.assertNotEqual(report["policy_sha256"], other["policy_sha256"])

    def test_hashes_and_placeholders_are_not_secrets(self):
        with tempfile.TemporaryDirectory() as name:
            repo = Path(name)
            def git(*args):
                subprocess.check_call(["git", "-C", name, *args], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            git("init")
            git("config", "user.name", "Fixture")
            git("config", "user.email", "fixture@example.invalid")
            (repo / "safe.txt").write_text("SHA256=" + hashlib.sha256(b"fixture").hexdigest() +
                                         "\nAPI_TOKEN=${TOKEN}\nPASSWORD=change-me\n")
            git("add", ".")
            git("commit", "-m", "fixture")
            self.assertTrue(scan_history(repo, "HEAD")["clean"])

    def test_invalid_policy_cannot_disable_builtins(self):
        for config in ({"rules": {"github-token": "never"}},
                       {"rules": {"custom-empty": "a*"}},
                       {"allowlist": [{"rule": "object-too-large", "match_sha256": "0"*64, "reason":"no"}]}):
            with self.subTest(config=config), self.assertRaises(ValueError):
                SecretPolicy(config)
