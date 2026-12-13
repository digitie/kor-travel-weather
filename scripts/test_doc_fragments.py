"""실제 Git 저장소에서 병렬 PR과 기록 접기를 검증한다."""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class JournalTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "test@example.org")
        self.git("config", "user.name", "Test")
        self.git("config", "core.autocrlf", "false")
        self.git("config", "commit.gpgsign", "false")
        self.parts = self.root / "docs/journal.d"
        self.parts.mkdir(parents=True)
        (self.parts / "README.md").write_text("guide")
        self.journal = self.root / "docs/journal.md"
        self.journal.write_bytes(b"## old\n")
        self.resume = self.root / "docs/resume.md"
        self.resume.write_text("priority")
        (self.root / "scripts").mkdir()
        for module in ("assemble_fragments", "check_fragment_policy"):
            shutil.copy(
                Path(__file__).with_name(module + ".py"), self.root / "scripts" / (module + ".py")
            )
        self.commit()

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, env=self.env).decode().strip()

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-qm", "record")

    def call(self, *args, ok=True):
        result = subprocess.run(
            [sys.executable, "-B", "scripts/" + args[0], *args[1:]],
            cwd=self.root,
            env=self.env,
            capture_output=True,
        )
        self.assertEqual(result.returncode == 0, ok, result.stderr)
        return result.stdout

    def part(self, name):
        path = self.parts / (name + ".md")
        path.write_bytes(f"## 2026-12-13 — {name}\n\n- 다음: 확인\n".encode())
        return path

    def test_parallel_and_fold(self):
        for name in ("a", "b"):
            self.git("switch", "-qc", name, "main")
            self.part(name)
            self.commit()
            self.call("check_fragment_policy.py", "main")
        self.git("switch", "-q", "main")
        for name in ("a", "b"):
            self.git("merge", "--no-ff", "-qm", name, name)
        self.git("switch", "-qc", "fold")
        before = self.journal.read_bytes()
        block = self.call("assemble_fragments.py", "--print", "journal")
        self.assertEqual(block.count(b"## "), 2)
        self.assertLess(block.index("— b".encode()), block.index("— a".encode()))
        self.assertEqual(before, self.journal.read_bytes())
        self.call("assemble_fragments.py", "--apply", "--base", "main")
        self.assertEqual(self.journal.read_bytes(), block + before)
        self.assertEqual([p.name for p in self.parts.iterdir()], ["README.md"])
        self.commit()
        self.call("check_fragment_policy.py", "main")
        self.call("assemble_fragments.py", "--apply", "--base", "main")
        self.assertEqual(self.git("status", "--porcelain"), "")

    def test_no_overwrite_or_loss(self):
        path = self.part("merged")
        self.commit()
        self.git("switch", "-qc", "other")
        path.write_bytes(path.read_bytes() + b"edit\n")
        self.call("assemble_fragments.py", "--apply", "--base", "main", ok=False)
        self.commit()
        self.call("check_fragment_policy.py", "main", ok=False)
        path.unlink()
        self.commit()
        self.call("check_fragment_policy.py", "main", ok=False)

    def test_canonical_changes(self):
        self.git("switch", "-qc", "work")
        self.resume.write_text("next")
        self.commit()
        self.call("check_fragment_policy.py", "main")
        self.part("work")
        self.commit()
        self.call("check_fragment_policy.py", "main", ok=False)
        self.git("restore", "--source=main", "docs/resume.md")
        self.journal.write_bytes(b"## new\n" + self.journal.read_bytes())
        self.commit()
        self.call("check_fragment_policy.py", "main", ok=False)

    def test_missing_and_destructive_changes(self):
        self.git("switch", "-qc", "feature")
        (self.root / "code").write_text("code")
        self.commit()
        self.call("check_fragment_policy.py", "main", ok=False)
        self.part("new")
        self.journal.write_bytes(b"")
        self.commit()
        self.call("check_fragment_policy.py", "main", ok=False)

    def test_fold_protects_resume_and_preserves_order(self):
        old = self.part("first")
        self.commit()
        new = self.part("second")
        self.commit()
        self.git("switch", "-qc", "fold")
        self.journal.write_bytes(new.read_bytes() + b"\n" + self.journal.read_bytes())
        new.unlink()
        self.commit()
        self.call("check_fragment_policy.py", "main", ok=False)
        self.git("restore", "--source=main", "docs")
        self.commit()
        self.journal.write_bytes(old.read_bytes() + b"\n" + self.journal.read_bytes())
        old.unlink()
        self.commit()
        self.call("check_fragment_policy.py", "main")
        self.resume.unlink()
        self.commit()
        self.call("check_fragment_policy.py", "main", ok=False)

    def test_malformed(self):
        path = self.part("bad")
        valid = path.read_bytes()
        for bad in (
            b"",
            b"plain",
            b"\xef\xbb\xbf" + valid,
            valid + b"\r\n",
            valid + b"<<<<<<< HEAD",
            valid + b"# h1",
            valid.replace(b"12-13", b"02-31"),
        ):
            with self.subTest(bad=bad):
                path.write_bytes(bad)
                self.call("assemble_fragments.py", "--check", ok=False)
        path.write_bytes(valid)
        path.rename(self.parts / "bad name.md")
        self.call("assemble_fragments.py", "--check", ok=False)


if __name__ == "__main__":
    unittest.main()
