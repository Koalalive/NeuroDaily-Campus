from contextlib import closing
import os
from pathlib import Path
from shutil import which
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import unittest

from neurodaily.campus_accounts import Accounts
from neurodaily.campus_backup import backup, restore


@unittest.skipUnless(which("openssl"), "OpenSSL CMS is required for campus backups")
class CampusBackupTests(unittest.TestCase):
    def test_encrypted_snapshot_restores_live_database_and_workspace(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            cert, identity = root / "recipient.pem", root / "identity.pem"
            subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                            "-subj", "/CN=Fixture", "-out", str(cert), "-keyout", str(identity)],
                           check=True, capture_output=True)
            data = root / "data"
            data.mkdir()
            (data / "settings.json").write_text('{"scheduled":{"enabled":true}}')
            (data / "report.html").write_text("<html>Fixture research document</html>")
            (data / "worker-transient").mkdir()
            (data / "worker-transient" / "private.json").write_text("{}")
            database = data / "accounts.sqlite3"
            accounts = Accounts(data)
            account = accounts.register("fixture", "isolated test password")
            token = accounts.issue_session("fixture", account.workspace, "", account.salt)
            accounts.issue_reset_code("fixture")
            with closing(sqlite3.connect(database)) as writer:
                writer.execute("PRAGMA journal_mode=WAL")
                writer.execute("CREATE TABLE account (name TEXT)")
                writer.execute("INSERT INTO account VALUES ('fixture')")
                writer.commit()
                self.assertTrue(database.with_suffix(".sqlite3-wal").exists())
                snapshot = backup(data, root / "exports", cert, 14)
            self.assertNotIn(b"Fixture research document", snapshot.read_bytes())
            restored = root / "restored"
            previous_mask = os.umask(0o022)
            try:
                restore(snapshot, restored, cert, identity)
            finally:
                os.umask(previous_mask)
            self.assertEqual(restored.stat().st_mode & 0o777, 0o700)
            self.assertEqual((restored / "settings.json").stat().st_mode & 0o777, 0o600)
            with closing(sqlite3.connect(restored / "accounts.sqlite3")) as reader:
                self.assertEqual(reader.execute("SELECT name FROM account").fetchall(), [("fixture",)])
                self.assertEqual(reader.execute("SELECT username FROM accounts").fetchall(), [("fixture",)])
                self.assertEqual(reader.execute("SELECT COUNT(*) FROM sessions").fetchone()[0], 0)
                self.assertEqual(reader.execute("SELECT COUNT(*) FROM password_resets").fetchone()[0], 0)
            self.assertEqual(accounts.session_workspace("fixture", token), account.workspace)
            self.assertEqual((restored / "settings.json").read_bytes(), (data / "settings.json").read_bytes())
            self.assertEqual((restored / "report.html").read_bytes(), (data / "report.html").read_bytes())
            self.assertFalse((restored / "worker-transient").exists())
            with self.assertRaises(ValueError):
                restore(snapshot, restored, cert, identity)
            corrupted = root / "corrupted.cms"
            payload = bytearray(snapshot.read_bytes())
            payload[-48] ^= 1
            corrupted.write_bytes(payload)
            with self.assertRaises(subprocess.CalledProcessError):
                restore(corrupted, root / "bad-restore", cert, identity)
            self.assertFalse((root / "bad-restore").exists())
