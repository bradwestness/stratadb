"""Run with python3 scripts/code-quality/tests/ci_test.py (requires PyYAML)."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[3]
with (ROOT / ".github/workflows/ci.yml").open(encoding="utf-8") as file:
    JOBS = yaml.safe_load(file)["jobs"]


class RequiredRustCheckTest(unittest.TestCase):
    def test_job_only_skips_after_successful_negative_path_detection(self):
        rust = JOBS["rust"]
        self.assertEqual(rust["needs"], "changes")
        self.assertEqual(
            rust["if"],
            "${{ always() && (needs.changes.result != 'success' || "
            "needs.changes.outputs.rust != 'false') }}",
        )
        guard = rust["steps"][0]
        self.assertEqual(
            guard["env"],
            {
                "CHANGES_RESULT": "${{ needs.changes.result }}",
                "RUST_CHANGED": "${{ needs.changes.outputs.rust }}",
            },
        )
        for status, output, expected in [
            ("success", "true", 0),
            ("success", "", 1),
            ("failure", "", 1),
            ("cancelled", "false", 1),
            ("skipped", "false", 1),
        ]:
            with self.subTest(status=status, output=output):
                result = subprocess.run(
                    ["bash", "-e", "-c", guard["run"]],
                    env={**os.environ, "CHANGES_RESULT": status, "RUST_CHANGED": output},
                    capture_output=True,
                    check=False,
                )
                self.assertEqual(result.returncode, expected, result.stdout)


class ChangedPathsTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.temp = Path(temp.name)
        self.repo = self.temp / "repo"
        self.repo.mkdir()
        self.output = self.temp / "output"
        self.git("init", "--quiet")
        self.git("config", "user.email", "quality-test@example.invalid")
        self.git("config", "user.name", "Quality Gate Test")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "core.quotePath", "true")
        self.git("commit", "--quiet", "--allow-empty", "-m", "Base")

    def git(self, *args):
        return subprocess.check_output(
            ["git", *args], cwd=self.repo, text=True
        ).strip()

    def commit(self):
        self.git("add", "--all")
        self.git("commit", "--quiet", "-m", "Update paths")
        return self.git("rev-parse", "HEAD")

    def run_filter(self, event, base, head):
        script = next(step["run"] for step in JOBS["changes"]["steps"] if step.get("id") == "filter")
        return subprocess.run(
            ["bash", "-c", script],
            cwd=self.repo,
            env={
                **os.environ,
                "EVENT_NAME": event,
                "PR_BASE": base,
                "PR_HEAD": head,
                "PUSH_BEFORE": base,
                "HEAD_SHA": head,
                "RUNNER_TEMP": str(self.temp),
                "GITHUB_OUTPUT": str(self.output),
            },
            capture_output=True,
            check=False,
        )

    def test_detects_quoted_source_paths_and_source_renames(self):
        base = self.git("rev-parse", "HEAD")
        source = self.repo / "é\npage.TS"
        source.write_text("export {};\n", encoding="utf-8")
        head = self.commit()
        result = self.run_filter("pull_request", base, head)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("rust=true", self.output.read_text(encoding="utf-8").splitlines())

        self.output.write_text("", encoding="utf-8")
        source.rename(self.repo / "page.md")
        result = self.run_filter("push", head, self.commit())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("rust=true", self.output.read_text(encoding="utf-8").splitlines())

    def test_docs_only_change_can_skip_rust(self):
        base = self.git("rev-parse", "HEAD")
        (self.repo / "README.md").touch()
        result = self.run_filter("pull_request", base, self.commit())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("rust=false", self.output.read_text(encoding="utf-8").splitlines())

    def test_failed_diff_does_not_emit_a_skip(self):
        result = self.run_filter("push", self.git("rev-parse", "HEAD"), "missing-head")
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main()
