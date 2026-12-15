"""Unit tests for messages.py, the text more than one backfillctl command prints.

Each builder is pinned to its exact words, since keeping the commands from
drifting apart is the module's point. Also checked: that messages.py stays a
leaf module (shared.py imports it, so importing back would be a cycle).
"""

import ast
import contextlib
import io
import os
import unittest
import unittest.mock
from pathlib import Path

from _support import flat, messages, shared, stderr_of


def runtime_imports(source: str) -> set[str]:
    """Top-level modules that source imports when run, '.' for a relative
    import. Top level only: imports under 'if TYPE_CHECKING:' never run."""
    imported = set()
    for node in ast.parse(source).body:
        if isinstance(node, ast.Import):
            imported |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            imported.add("." if node.level else node.module.split(".")[0])
    return imported


class LeafModuleTest(unittest.TestCase):
    def test_imports_nothing_from_backfillctl_at_runtime(self):
        imported = runtime_imports(Path(messages.__file__).read_text())
        self.assertTrue(imported)  # the parse found messages.py's imports
        self.assertEqual(imported & {"backfillctl", "."}, set())

    def test_runtime_imports_sees_each_form_of_package_import(self):
        for line in (
            "import backfillctl.shared",
            "from backfillctl import shared",
            "from backfillctl.shared import x",
            "from . import shared",
            "from .shared import x",
        ):
            with self.subTest(line=line):
                self.assertTrue(runtime_imports(line) & {"backfillctl", "."})
        guarded = "if TYPE_CHECKING:\n    from backfillctl.shared import x\n"
        self.assertEqual(runtime_imports(guarded), set())


class FormatTest(unittest.TestCase):
    def test_format_bytes(self):
        for num, text in (
            (None, "?"),
            (0, "0 B"),
            (1023, "1023 B"),
            (1024, "1.0 KiB"),
            (1536 * 1024**2, "1.5 GiB"),
            (5 * 1024**5, "5120.0 TiB"),  # no unit above TiB
        ):
            with self.subTest(num=num):
                self.assertEqual(messages.format_bytes(num), text)

    def test_osd_list_sorts_by_id(self):
        self.assertEqual(messages.osd_list([682, 74, 9]), "osd.9, osd.74, osd.682")
        self.assertEqual(messages.osd_list([]), "")


class NoteCellTest(unittest.TestCase):
    def test_blocking_reason(self):
        self.assertEqual(
            messages.blocking_reason(31, 91.04),
            "osd.31 projected at 91.0%, at or over backfillfull_ratio",
        )

    def test_companion_note(self):
        self.assertEqual(messages.companion_note(3), "companion of shard 3")
        self.assertEqual(
            messages.companion_note("-", of_blocker=True),
            "companion of blocker shard -",
        )


class ProgressNoteTest(unittest.TestCase):
    def test_printed_only_for_an_estimate(self):
        for progress, printed in (
            ([], False),
            ([(50.0, True), (100.0, True)], False),
            ([(None, False)], False),  # no figure, so no '~' to explain
            ([(50.0, True), (10.0, False)], True),
        ):
            with self.subTest(progress=progress):
                text = stderr_of(messages.print_progress_note, iter(progress))
                self.assertEqual(text.startswith("NOTE: ~ marks PROGRESS"), printed)
                self.assertEqual(text == "", not printed)


class ProgressHeldNoteTest(unittest.TestCase):
    @staticmethod
    def pin(pgid, shard):
        return shared.Cancellation(pgid, shard, 1, 2, 0, "s", 90.0)

    def test_counts_shards_and_names_their_pgs(self):
        past = [self.pin("1.1", 0), self.pin("1.1", 4), self.pin("7.2", "-")]
        held = shared.ProgressHeld(past, [self.pin("2.1", 3)])
        self.assertEqual(
            stderr_of(messages.print_progress_held, 20.0, held),
            "NOTE: --max-progress kept running 3 shard(s) in 2 PG(s) further than "
            "20% (1.1(0,4), 7.2); 1 shard(s) in 1 PG(s) with progress only from "
            "Ceph's counters (2.1(3)). Pinning other shards of the same PGs does not cost these "
            "their progress: they resume where they were once the PG re-peers.",
        )

    def test_names_at_most_max_named_pgs(self):
        past = [self.pin(f"1.{i}", 0) for i in range(messages.MAX_NAMED + 2)]
        text = stderr_of(
            messages.print_progress_held, 20.0, shared.ProgressHeld(past, [])
        )
        self.assertIn(", and 2 more)", text)

    def test_silent_when_nothing_held(self):
        held = shared.ProgressHeld([], [])
        self.assertEqual(stderr_of(messages.print_progress_held, 20.0, held), "")


class NamedListTest(unittest.TestCase):
    def tearDown(self):
        messages.name_all_items(False)

    def test_names_at_most_max_named(self):
        items = [str(i) for i in range(messages.MAX_NAMED + 3)]
        self.assertEqual(
            messages.named_list(items),
            ", ".join(items[: messages.MAX_NAMED]) + ", and 3 more",
        )
        self.assertEqual(messages.named_list(items[:2]), "0, 1")

    def test_names_all_after_name_all_items(self):
        items = [str(i) for i in range(messages.MAX_NAMED + 3)]
        messages.name_all_items()
        self.assertEqual(messages.named_list(items), ", ".join(items))


class PgidFilterNoteTest(unittest.TestCase):
    def capture(self, f):
        return stderr_of(
            messages.print_pgid_filter, "--pgs", f, "have movement", "not moving"
        )

    def test_all_matched(self):
        self.assertEqual(
            self.capture(shared.PgidFilter(1, 1, [])),
            "NOTE: --pgs: 1 of 1 given PG id(s) have movement.",
        )

    def test_unmatched_ids_are_named_with_what_else_they_may_be(self):
        self.assertEqual(
            self.capture(shared.PgidFilter(3, 1, ["19.yyy", "19.zzz"])),
            "NOTE: --pgs: 1 of 3 given PG id(s) have movement; 2 matched nothing "
            "(not moving, or a typo): 19.yyy, 19.zzz.",
        )


class WarnChainsTest(unittest.TestCase):
    def test_warning_gives_whole_entries_in_apply_order(self):
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            messages.warn_chains({"19.9": [(7, 8), (20, 30), (682, 20)]})
        text = err.getvalue()
        # Unwrapped, for copy-pasting.
        self.assertIn("\n  ceph osd pg-upmap-items 19.9 7 8 20 30 682 20\n", text)
        self.assertIn("the pins of 1 PG(s) chain", flat(text))
        # The PG is named by its command only, not listed again in the prose.
        self.assertEqual(text.count("19.9"), 1)
        self.assertIn("pgremapper cannot apply", flat(text))
        self.assertIn("removes part of such a chain as stale", flat(text))


def totals(**kwargs) -> shared.PinTotals:
    """PinTotals for 2 requested shards of 3 GiB in all, overridden by kwargs."""
    return shared.PinTotals(
        requested=2, pgs=1, others=0, blockers=0, size_bytes=3 * 1024**3, unknown_size=0
    )._replace(**kwargs)


class PinSummaryTest(unittest.TestCase):
    def summary(self, t, skipped=(), **kwargs):
        return stderr_of(
            messages.print_pin_summary, "2 moving shard(s)", t, list(skipped), **kwargs
        )

    def test_plain(self):
        self.assertEqual(
            self.summary(totals()),
            "2 moving shard(s) can be pinned back, ~3.0 GiB of data; "
            "0 cannot be pinned.",
        )

    def test_unknown_size_share_and_unjudged(self):
        self.assertEqual(
            self.summary(
                totals(unknown_size=1),
                share=", 0.5% of its capacity",
                unjudged=True,
            ),
            "2 moving shard(s) can be pinned back, ~3.0 GiB of data (+1 of unknown "
            "size), 0.5% of its capacity; 0 cannot be judged or pinned.",
        )

    def test_companions_and_blockers(self):
        self.assertTrue(
            self.summary(totals(others=3)).endswith(
                " 3 more shard(s), moving to other OSDs, are pinned too (companions)."
            )
        )
        self.assertTrue(
            self.summary(totals(others=3, blockers=1)).endswith(
                "are pinned too (companions; blockers: 1)."
            )
        )

    def test_skipped_are_counted_then_listed_by_reason(self):
        skipped = [shared.Skipped("7.2", "-", "why"), shared.Skipped("19.1", 3, "x")]
        self.assertEqual(
            self.summary(totals(), skipped),
            "2 moving shard(s) can be pinned back, ~3.0 GiB of data; "
            "2 cannot be pinned. why: 7.2 x: 19.1(3)",
        )

    def test_one_line_per_reason_then_its_pgs(self):
        err = io.StringIO()
        skipped = [
            shared.Skipped("7.2", "-", "a"),
            shared.Skipped("19.1", 3, "b"),
            shared.Skipped("19.1", 5, "b"),
            shared.Skipped("19.2", 0, "a"),
        ]
        with contextlib.redirect_stderr(err):
            messages.print_pin_summary("4 moving shard(s)", totals(), skipped)
        self.assertTrue(
            err.getvalue().endswith("\n  a:\n    7.2, 19.2(0)\n  b:\n    19.1(3,5)\n")
        )

    def test_a_long_pg_list_stays_on_one_line(self):
        err = io.StringIO()
        skipped = [shared.Skipped(f"19.{i:x}", 0, "a") for i in range(100)]
        with contextlib.redirect_stderr(err):
            messages.print_pin_summary("1 moving shard(s)", totals(), skipped)
        last = err.getvalue().splitlines()[-1]
        self.assertEqual(last, "    " + ", ".join(f"19.{i:x}(0)" for i in range(100)))

    def test_the_first_pgs_example_goes_under_its_reason(self):
        err = io.StringIO()
        skipped = [
            shared.Skipped("7.2", "-", "a", "first"),
            shared.Skipped("19.2", 0, "a", "second"),
        ]
        with contextlib.redirect_stderr(err):
            messages.print_pin_summary("2 moving shard(s)", totals(), skipped)
        self.assertTrue(
            err.getvalue().endswith("\n  a:\n    e.g. 7.2: first\n    7.2, 19.2(0)\n")
        )


class SkippedByReasonTest(unittest.TestCase):
    def test_reasons_in_first_appearance_order_with_a_pgs_shards_merged(self):
        skipped = [
            shared.Skipped("7.2", "-", "a"),
            shared.Skipped("7.2", "-", "a"),  # two missing replicas of one PG
            shared.Skipped("19.1", 3, "b"),
            shared.Skipped("19.1", 5, "b"),
            shared.Skipped("19.1", 7, "a"),
        ]
        self.assertEqual(
            messages.skipped_by_reason(skipped),
            {"a": ["7.2", "19.1(7)"], "b": ["19.1(3,5)"]},
        )

    def test_none(self):
        self.assertEqual(messages.skipped_by_reason([]), {})


class TtyStringIO(io.StringIO):
    """A StringIO that passes for a terminal."""

    def isatty(self) -> bool:
        return True


def styled_stderr_of(fn, env: dict[str, str], *, tty: bool = True) -> str:
    """Call fn with stderr a terminal (or not) and env as NO_COLOR/TERM, and
    return what it printed, verbatim.
    """
    err = TtyStringIO() if tty else io.StringIO()
    env = {"NO_COLOR": "", "TERM": "xterm-256color"} | env
    with (
        contextlib.redirect_stderr(err),
        unittest.mock.patch.dict(os.environ, env),
        # No blank line separating it from an earlier test's paragraph.
        unittest.mock.patch.object(messages.stderr_para, "printed", False),
    ):
        fn()
    return err.getvalue()


class EmphasisTest(unittest.TestCase):
    def test_emphasized_on_a_terminal(self):
        text = styled_stderr_of(lambda: messages.stderr_para("x", emphasized=True), {})
        self.assertEqual(text, f"{messages.EMPHASIS_ON}x{messages.EMPHASIS_OFF}\n")

    def test_plain_when_not_emphasized(self):
        self.assertEqual(styled_stderr_of(lambda: messages.stderr_para("x"), {}), "x\n")

    def test_plain_off_a_terminal_with_no_color_or_on_a_dumb_terminal(self):
        def para():
            messages.stderr_para("x", emphasized=True)

        for env, tty in (
            ({}, False),
            ({"NO_COLOR": "1"}, True),
            ({"TERM": "dumb"}, True),
        ):
            with self.subTest(env=env, tty=tty):
                self.assertEqual(styled_stderr_of(para, env, tty=tty), "x\n")

    def test_wrapped_before_styling(self):
        # Escape codes counted as width would wrap the line short.
        words = " ".join(["word"] * 50)
        plain = styled_stderr_of(lambda: messages.stderr_para(words), {})
        styled = styled_stderr_of(
            lambda: messages.stderr_para(words, emphasized=True), {}
        )
        self.assertEqual(
            styled, f"{messages.EMPHASIS_ON}{plain[:-1]}{messages.EMPHASIS_OFF}\n"
        )


class BalancerWarningTest(unittest.TestCase):
    def test_note_is_the_advice(self):
        self.assertEqual(
            stderr_of(messages.print_balancer_warning),
            "WARNING: turn off the upmap balancer ('ceph balancer off') for as long "
            "as these upmaps should hold, or it may undo them.",
        )

    def test_note_is_emphasized_on_a_terminal(self):
        text = styled_stderr_of(messages.print_balancer_warning, {})
        self.assertTrue(text.startswith(messages.EMPHASIS_ON + "WARNING: turn off"))
        self.assertTrue(text.endswith(messages.EMPHASIS_OFF + "\n"))


class PinFooterTest(unittest.TestCase):
    def test_only_the_cost_of_cancelling_and_the_balancer_by_default(self):
        self.assertEqual(
            stderr_of(messages.print_pin_footer, {}),
            flat(messages.CANCEL_NOTE)
            + " "
            + stderr_of(messages.print_balancer_warning),
        )

    def test_chains_then_extra_notes_then_the_cost(self):
        text = stderr_of(
            messages.print_pin_footer, {"19.9": [(7, 8)]}, ["NOTE: extra."]
        )
        self.assertLess(text.index("WARNING: the pins"), text.index("NOTE: extra."))
        self.assertTrue(
            text.endswith(
                "NOTE: extra. "
                + flat(messages.CANCEL_NOTE)
                + " "
                + stderr_of(messages.print_balancer_warning)
            )
        )


class PlacementTextTest(unittest.TestCase):
    def test_targets_clause(self):
        self.assertEqual(
            messages.targets_clause(90.0, 91.5),
            "projected at or below --max-target-util 90% (backfillfull_ratio 91.5%)",
        )

    def test_unplaceable_first_few_then_the_caveat(self):
        text = stderr_of(
            messages.print_unplaceable,
            iter([("19.1", 3, "(headed for osd.31)"), ("7.2", "-", "off osd.4")]),
        )
        self.assertEqual(
            text,
            "Shards with no legal target: 19.1 shard 3 (headed for osd.31), "
            "7.2 shard - off osd.4. " + flat(messages.unplaceable_note()),
        )
        self.assertIn("ran out of room (--max-target-util), or", text)

    def test_unplaceable_note_names_the_guards_given(self):
        text = stderr_of(
            messages.print_unplaceable,
            iter([("7.2", "-", "(headed for osd.4)")]),
            "the OSD it was headed for",
        )
        self.assertIn(
            "no target at or below --max-target-util would end up below the OSD "
            "it was headed for, or",
            text,
        )

    def test_nothing_when_everything_is_placed(self):
        self.assertEqual(stderr_of(messages.print_unplaceable, iter([])), "")


class ShedTextTest(unittest.TestCase):
    def test_level_text(self):
        self.assertEqual(messages.level_text(55.0), "55%")
        self.assertEqual(messages.level_text(72.25), "72.25%")
        self.assertEqual(messages.level_text(52.34567), "52.35%")

    def test_named_list_caps_and_counts(self):
        self.assertEqual(messages.named_list(["a", "b"]), "a, b")
        items = [str(i) for i in range(messages.MAX_NAMED + 3)]
        self.assertTrue(messages.named_list(items).endswith(", 9, and 3 more"))

    def test_chained_text_is_shared_by_left_alone_clause(self):
        self.assertIn(messages.chained_text(2), messages.left_alone_clause(1, 2))

    def test_left_alone_clause(self):
        self.assertEqual(messages.left_alone_clause(0, 0), "")
        self.assertEqual(
            messages.left_alone_clause(1, 2),
            " PGs left alone: 1 not active, or degraded, undersized, recovering "
            "or peering (re-run once they settle); 2 whose upmap pairs chain "
            "(A->B, B->C), which pgremapper would break.",
        )

    def test_shed_outcome(self):
        text = stderr_of(
            messages.print_shed_outcome,
            "the sources",
            moved=2,
            moved_bytes=3 * 1024**2,
            unplaceable=1,
            kept=4,
            diverted=0,
            pinned=1,
            stuck=[],
            unexplained=["1.2"],
        )
        self.assertEqual(
            text,
            "Proposed 2 move(s) off the sources, 3.0 MiB, 1 unplaceable, 4 left in "
            "place (their OSD is below the level); 0 blocking shard(s) diverted, 1 "
            "pinned back. PGs that will stay backfill_toofull: 0; "
            "backfill_toofull now, blocker unidentified: 1 (1.2). Their NOTE "
            "(JSON: 'note') says why.",
        )
        text = stderr_of(
            messages.print_shed_outcome,
            "x",
            moved=0,
            moved_bytes=0,
            unplaceable=0,
            kept=None,
            diverted=0,
            pinned=0,
            stuck=[],
            unexplained=[],
        )
        self.assertNotIn("left in place", text)
        self.assertTrue(text.endswith("blocker unidentified: 0."), text)

    def test_shed_outcome_caps_the_pgs_named(self):
        stuck = [f"1.{i:x}" for i in range(messages.MAX_NAMED + 2)]
        text = stderr_of(
            messages.print_shed_outcome,
            "x",
            moved=1,
            moved_bytes=0,
            unplaceable=0,
            kept=None,
            diverted=0,
            pinned=0,
            stuck=stuck,
            unexplained=[],
        )
        self.assertIn(f"backfill_toofull: {len(stuck)} (1.0, ", text)
        self.assertIn("1.9, and 2 more);", text)

    def test_still_above_names_the_fullest_and_counts_the_rest(self):
        above = [(o, 80.0 + o) for o in range(12)]
        text = stderr_of(messages.print_still_above, "source(s)", 60.0, above)
        self.assertTrue(
            text.startswith(
                "12 source(s) projected to stay at or above the 60% level: "
                "osd.11 (91.0%), osd.10 (90.0%), osd.9 (89.0%),"
            ),
            text,
        )
        self.assertTrue(text.endswith("osd.2 (82.0%), and 2 more."), text)
        self.assertEqual(stderr_of(messages.print_still_above, "x", 60.0, []), "")

    def test_level_unplaceable(self):
        text = stderr_of(messages.print_level_unplaceable, 3, "their source")
        self.assertTrue(
            text.startswith(
                "NOTE: 3 shard(s) found no target at or below --max-target-util "
                "that would end up below their source."
            ),
            text,
        )
        self.assertEqual(stderr_of(messages.print_level_unplaceable, 0, "x"), "")

    def test_stalled(self):
        text = stderr_of(messages.print_stalled, ["1.0", "2.a"])
        self.assertEqual(
            text,
            "NOTE: 2 PG(s) with no proposed move have a shard backfilling onto "
            "a source too full to take it (backfill_toofull), and are left as "
            "they are: 1.0, 2.a. See divert-toofull or cancel-backfill.",
        )
        self.assertEqual(stderr_of(messages.print_stalled, []), "")


if __name__ == "__main__":
    unittest.main()
