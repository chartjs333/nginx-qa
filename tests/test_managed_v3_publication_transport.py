"""Transport configuration and redacted failure contracts on both OSes."""
from pathlib import Path
import shlex
import tempfile
import unittest

from nginx_qa.managed_git_safety import GitOperationFailed
from nginx_qa.managed_v3_publication import remote_env


class PublicationTransportTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.token, self.ca, self.key, self.hosts = [self.root / name for name in ("token", "ca", "key", "hosts")]
        for p in (self.token, self.ca, self.key, self.hosts):
            p.write_text("fixture only")
        self.repo = "example.invalid/org/repo"
        self.https = {"url": "https://example.invalid/org/repo.git", "token_file": str(self.token), "ca_file": str(self.ca)}
        self.ssh = {"url": "ssh://git@example.invalid/org/repo.git", "ssh_key": str(self.key), "known_hosts": str(self.hosts)}

    def test_https_trust_and_transport_scoped(self):
        with remote_env(self.repo, self.https) as (url, env):
            self.assertEqual(url, self.https["url"])
            self.assertEqual(env["GIT_ALLOW_PROTOCOL"], "https")
            self.assertEqual(env["GIT_SSL_CAINFO"], str(self.ca.absolute()))
            self.assertNotIn("GIT_SSL_NO_VERIFY", env)
            self.assertNotIn("GIT_SSH_COMMAND", env)
            self.assertNotIn("fixture only", repr(env))
            askpass = Path(env["GIT_ASKPASS"])
            self.assertTrue(askpass.is_file())
        self.assertFalse(askpass.exists())

    def test_ssh_trust_and_transport_scoped(self):
        with remote_env(self.repo, self.ssh) as (_, env):
            self.assertEqual(env["GIT_ALLOW_PROTOCOL"], "ssh")
            self.assertNotIn("GIT_ASKPASS", env)
            self.assertNotIn("SSH_AUTH_SOCK", env)
            options = shlex.split(env["GIT_SSH_COMMAND"])
            for option in ("IdentityAgent=none", "StrictHostKeyChecking=yes", "UpdateHostKeys=no",
                           "IdentitiesOnly=yes", "ForwardAgent=no", "ClearAllForwardings=yes"):
                self.assertIn(option, options)
            self.assertIn("UserKnownHostsFile=" + str(self.hosts.absolute()), options)

    def test_invalid_target_credential_and_creation_configuration_rejected(self):
        for config in ({}, {**self.https, "url": "https://other.invalid/org/repo.git"},
                       {**self.https, "url": "https://secret@example.invalid/org/repo.git"},
                       {**self.https, "allow_create": "yes"}, {**self.https, "token_file": []},
                       {**self.https, "ca_file": str(self.root / "missing")}, {**self.https, "ssh_key": str(self.key)},
                       {**self.ssh, "ca_file": str(self.ca)}, {**self.ssh, "token_file": str(self.token)},
                       {**self.ssh, "known_hosts": str(self.root / "missing")},
                       {**self.https, "url": "http://example.invalid/org/repo.git"}):
            with self.subTest(keys=list(config)), self.assertRaises(ValueError):
                with remote_env(self.repo, config):
                    self.fail("invalid publication config accepted")

    def test_trust_network_auth_failure_category_redacts_stderr(self):
        for message, category in ((b"SSL certificate problem: certificate detail", "GIT_TRANSPORT_TRUST_FAILED"),
                                  (b"Host key verification failed", "GIT_TRANSPORT_TRUST_FAILED"),
                                  (b"returned error: 403", "GIT_AUTH_OR_ACCESS_DENIED"),
                                  (b"connection refused", "GIT_NETWORK_FAILED")):
            failure = GitOperationFailed("push", message + b" private diagnostic")
            self.assertEqual(failure.category, category)
            self.assertEqual(str(failure), "Git operation failed: push")
