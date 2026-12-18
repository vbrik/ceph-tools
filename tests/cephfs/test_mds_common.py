"""Unit tests for cephfs/mds_common.py, the helpers MDS tools share."""

import contextlib
import io
import subprocess
import unittest
from unittest import mock

import mds_common as mc


def completed(returncode=0, stdout="", stderr=""):
    return subprocess.CompletedProcess([], returncode, stdout, stderr)


class MdsTellTest(unittest.TestCase):
    def test_mds_tell_builds_command_and_parses(self):
        with mock.patch.object(
            mc.subprocess, "run", return_value=completed(stdout='{"a": 1}')
        ) as run:
            self.assertEqual(mc.mds_tell("default:0", ["dump", "tree", "/d", "1"]), {"a": 1})
        self.assertEqual(
            run.call_args.args[0],
            ["ceph", "tell", "mds.default:0", "dump", "tree", "/d", "1", "--format=json"],
        )
        self.assertEqual(run.call_args.kwargs["timeout"], mc.MDS_TELL_TIMEOUT)

    def test_mds_tell_timeout_nonfatal_returns_none(self):
        with (
            mock.patch.object(
                mc.subprocess, "run", side_effect=subprocess.TimeoutExpired("ceph", 30)
            ),
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            self.assertIsNone(mc.mds_tell(0, ["ops"], fatal=False))
        self.assertIn("warning: ceph tell mds.0 ops failed: no answer within 30s", err.getvalue())

    def test_mds_tell_failure_fatal_exits_1(self):
        with (
            mock.patch.object(
                mc.subprocess, "run", return_value=completed(1, stderr="ENOENT")
            ),
            contextlib.redirect_stderr(io.StringIO()) as err,
            self.assertRaises(SystemExit) as cm,
        ):
            mc.mds_tell("default:0", ["dirfrag", "ls", "/d"])
        self.assertEqual(cm.exception.code, 1)
        self.assertIn("error: ceph tell mds.default:0 dirfrag ls /d failed: ENOENT", err.getvalue())


class ClientLsTest(unittest.TestCase):
    def test_client_ls_id_filter(self):
        with mock.patch.object(mc.subprocess, "run", return_value=completed(stdout="[]")) as run:
            self.assertEqual(mc.query_client_ls_live("default:0", client_id=42), {})
        self.assertEqual(
            run.call_args.args[0],
            ["ceph", "tell", "mds.default:0", "client", "ls", "id=42", "--format=json"],
        )
