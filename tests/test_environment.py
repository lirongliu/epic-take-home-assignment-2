"""Docker reads tolerate brief disconnects without repeating mutations."""

import subprocess
import unittest
from unittest.mock import patch

from intake_pipeline.service import environment


class DockerReadTests(unittest.TestCase):
    def run_docker(self, results, **kwargs):
        with (
            patch.object(environment.shutil, "which", return_value="/bin/docker"),
            patch.object(environment.subprocess, "run", side_effect=results) as run,
            patch.object(environment.time, "sleep") as sleep,
            patch.object(environment.sys, "stderr"),
        ):
            value = environment.docker("inspect", "container", capture=True, **kwargs)
            return value, run.call_count, sleep.call_count

    def failure(self, message="Cannot connect to the Docker daemon"):
        return subprocess.CompletedProcess(["docker"], 1, "", message)

    def test_transient_disconnect_recovers(self):
        result = self.run_docker(
            [self.failure(), subprocess.CompletedProcess(["docker"], 0, "[]", "")],
            retry_read=True,
        )
        self.assertEqual(result, ("[]", 2, 1))

    def test_persistent_disconnect_fails_after_three_reads(self):
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_docker([self.failure()] * 3, retry_read=True)

    def test_other_errors_are_not_retried(self):
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_docker([self.failure("No such object")], retry_read=True)

    def test_default_does_not_retry_mutations(self):
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_docker([self.failure()])
