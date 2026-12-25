"""Exercise the release check against a real, isolated Git index."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


SCANNER = Path(__file__).resolve().parents[1] / "scripts" / "check_secrets.py"


@unittest.skipUnless(shutil.which("git"), "Git is required for index checks")
class IndexChecks(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.repo = Path(temp.name)
        self.env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        self.git("init", "-q")
        self.fake = b"sk-" + b"Q" * 24

    def git(self, *args):
        subprocess.run(["git", *args], check=True, cwd=self.repo, env=self.env,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def scan(self, *args):
        result = subprocess.run([sys.executable, str(SCANNER), *args], cwd=self.repo,
                                env=self.env, capture_output=True)
        self.assertNotIn(self.fake, result.stdout + result.stderr)
        return result.returncode

    def test_staged_scans_index_even_after_file_was_changed_or_removed(self):
        path = self.repo / "public.txt"
        path.write_bytes(self.fake)
        self.git("add", "-f", "--", path.name)
        path.write_text("public")
        self.assertEqual(self.scan("--staged"), 1)
        path.unlink()
        self.assertEqual(self.scan("--staged"), 1)

    def test_unstaged_data_does_not_change_the_staged_result(self):
        path = self.repo / "消息样例.txt"
        path.write_text("public")
        self.git("add", "-f", "--", path.name)
        path.write_bytes(self.fake)
        self.assertEqual(self.scan(), 1)
        self.assertEqual(self.scan("--staged"), 0)
        self.git("add", "-f", "--", path.name)
        self.assertEqual(self.scan("--staged"), 1)

    @unittest.skipUnless(shutil.which("sh"), "Hook installation requires a POSIX shell")
    def test_installed_hook_blocks_a_forced_private_path(self):
        scripts = self.repo / "scripts"
        scripts.mkdir()
        shutil.copyfile(SCANNER, scripts / SCANNER.name)
        subprocess.run(["sh", str(SCANNER.with_name("install_git_hooks.sh"))],
                       check=True, cwd=self.repo, env=self.env, capture_output=True)
        (self.repo / ".env").write_text("personal")
        self.git("add", "-f", "--", ".env")
        result = subprocess.run(["sh", ".git/hooks/pre-commit"], cwd=self.repo, env=self.env,
                                capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"private path", result.stdout + result.stderr)

    def test_private_paths_are_blocked_even_without_token_patterns(self):
        for filename in ("config/profiles/subject.json", "config/email.json", "config/webhooks.json",
                         "output/history.json", "competition/pitch.md", ".omo/session.json", ".env"):
            with self.subTest(filename=filename):
                path = self.repo / filename
                path.parent.mkdir(exist_ok=True, parents=True)
                path.write_text("personal")
                self.git("add", "-f", "--", filename)
                self.assertEqual(self.scan("--staged"), 1)
                self.git("rm", "--cached", "--", filename)
