# cephfs-dir-inspect Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A CLI that explains why a named CephFS directory is stuck, from one size-checked `dump tree` on the rank that owns it.

**Architecture:** First move the helpers `mds-ops-pretty.py` and the new tool share into `cephfs/mds_common.py`. Then build `cephfs/cephfs-dir-inspect` in layers: pure analysis over the dump JSON (tested on the committed fixtures), text rendering, the safety layer (owning rank, size estimate), path → inode through the metadata pool, and finally capture, save/load and the CLI.

**Tech Stack:** Python ≥ 3.12, standard library only; `ceph`, `rados`, `ceph-dencoder` CLIs; pytest via `.venv/bin/python -m pytest`.

**Spec:** `docs/superpowers/specs/2026-12-18-cephfs-dir-inspect-design.md` (read it; this plan argues from it).

## Global Constraints

- Never send `dump tree` without an explicit depth; depth is 0 or 1 only.
- Never send `dump tree` when the estimate exceeds `--max-entries` (default `20000`); refuse with exit code 3.
- Every `ceph tell` has a timeout (`MDS_TELL_TIMEOUT = 30`); a hung MDS must not hang the tool.
- Size factors: `2000` bytes/entry at depth 0, `6500` at depth 1.
- Exit codes: 0 report printed; 1 error; 2 usage (argparse); 3 refused by the size check.
- Wording: pins without a visible owner are "unexplained", never "leaked".
- Target 17.2.5 dump formats (fixtures in `tests/cephfs/test-data/mds-stuck-fragmentdir-ceph1/`).
- Scripts start with `#!/usr/bin/env python3` and `# SPDX-License-Identifier: MIT`; no new dependencies.
- `mds-ops-pretty.py` keeps addressing `mds.<rank>` exactly as today; only the new tool uses `mds.<fs>:<rank>`.
- Ceph output may hold non-UTF-8 names: decode with `errors="replace"`.

## Review Focus

1. **The directory isn't in the owning rank's cache** (`dump tree` prints "root inode is not in cache", `dirfrag ls` errors): exit 1 with a one-line message, no traceback, no dump attempted after a failed `dirfrag ls`. → Task 5 test `test_dirfrag_ls_failure_aborts`.
2. **A directory over the limit** (the incident's 80k-entry dir): refused before any `dump tree` call is made. → Task 5 test `test_over_limit_never_dumps`.
3. **A hung MDS during an incident**: a `ceph tell` timeout gives exit 1 with the command named, promptly. → Task 7 test `test_dump_timeout_exits_1`.
4. **Depth-1 dumps that include child directories** (with their own dirfrags and dentries): the target is still found, and the child directory's dentries are not counted as the target's pins. → Task 2 test `test_child_dir_dentries_not_counted`.
5. **`/` or a trailing slash as DIR**: normalized; the root's dirfrag path is `""`. → Task 2 test `test_root_and_trailing_slash_match`.

---

## File Structure

- `cephfs/mds_common.py` (create): helpers shared by MDS tools: `ceph tell` with timeout, active ranks, `client ls`, inode → path via backtrace, op-description regexes, constants.
- `cephfs/mds-ops-pretty.py` (modify): imports those helpers instead of defining them.
- `cephfs/cephfs-dir-inspect` (create, executable): the tool. Sections in order: analysis, rendering, size/rank, capture, CLI.
- `pyproject.toml` (modify): pytest `pythonpath` gains `"cephfs"` so tests can `import mds_common`.
- `tests/cephfs/test_mds_common.py` (create), `tests/cephfs/test_cephfs_dir_inspect.py` (create), `tests/cephfs/test_mds_ops_pretty.py` (modify mock targets only).
- `README.md` (modify): one entry under the CephFS tools.

Tests load the hyphenated script as `test_cephfs_hog_watch.py` does (`importlib.machinery.SourceFileLoader("cephfs_dir_inspect", SCRIPT)`), module alias `di`. Fixture dir constant: `FIX = Path(REPO_ROOT, "tests/cephfs/test-data/mds-stuck-fragmentdir-ceph1")`.

---

### Task 1: Extract `mds_common.py`

**Files:**
- Create: `cephfs/mds_common.py`
- Modify: `cephfs/mds-ops-pretty.py` (helpers at lines ~44–58, 243–360, 463–546)
- Modify: `pyproject.toml` (`[tool.pytest.ini_options] pythonpath`)
- Create: `tests/cephfs/test_mds_common.py`
- Modify: `tests/cephfs/test_mds_ops_pretty.py` (mock targets only)

**Interfaces:**
- Produces (in `mds_common`):
  - constants `MDS_TELL_TIMEOUT = 30`, `LOOKUP_TIMEOUT = 10`, `ROOT_INO = 0x1`, `MDSDIR_INO_OFFSET, MDSDIR_INO_END = 0x100, 0x200`, `DESC_RE`, `INODE_ARGS_RE`, `INTERNAL_RE` (moved verbatim)
  - `mds_tell(target: str | int, args: list[str], fatal: bool = True, timeout: float = MDS_TELL_TIMEOUT) -> object | None` — runs `ceph tell mds.<target> <args...> --format=json`; on failure or timeout prints `"{error|warning}: ceph tell mds.<target> <args joined by space> failed: <err>"` to stderr, then `sys.exit(1)` if fatal else returns None.
  - `get_active_ranks(fs: str | None = None) -> list[int]` (moved; with `fs`, runs `ceph fs status <fs> --format=json`)
  - `_parse_client_records(records) -> dict[int, dict]`, `query_client_ls_live(mds_rank: str | int, client_id: int | None = None) -> dict | None` (moved; `client_id` appends the filter `id=<client_id>`)
  - `_run_lookup(cmd, **kw)`, `_rados_inode_path(inode_hex: str, pool: str) -> str | None`, `fmt_dur(secs: float) -> str` (moved verbatim)
- `mds-ops-pretty.py` keeps `query_mds_dump(op_type, mds_rank, fatal=True)` as a one-line wrapper over `mds_tell(mds_rank, [op_type], fatal)` and imports the moved names with `from mds_common import ...` so existing `mock.patch.object(mop, ...)` targets keep working.

- [ ] **Step 1: Write failing tests in `tests/cephfs/test_mds_common.py`**

```python
import mds_common as mc

def test_mds_tell_builds_command_and_parses():   # patch mc.subprocess.run → returncode 0, stdout '{"a": 1}'
    assert mc.mds_tell("default:0", ["dump", "tree", "/d", "1"]) == {"a": 1}
    assert run.call_args.args[0] == ["ceph", "tell", "mds.default:0", "dump", "tree", "/d", "1", "--format=json"]
    assert run.call_args.kwargs["timeout"] == mc.MDS_TELL_TIMEOUT

def test_mds_tell_timeout_nonfatal_returns_none():  # run raises TimeoutExpired
    assert mc.mds_tell(0, ["ops"], fatal=False) is None
    # stderr contains "warning: ceph tell mds.0 ops failed: no answer within 30s"

def test_mds_tell_failure_fatal_exits_1():          # returncode 1 → SystemExit(1)

def test_client_ls_id_filter():
    mc.query_client_ls_live("default:0", client_id=42)
    assert run.call_args.args[0] == ["ceph", "tell", "mds.default:0", "client", "ls", "id=42", "--format=json"]
```

- [ ] **Step 2: Run to verify they fail**

Run: `.venv/bin/python -m pytest tests/cephfs/test_mds_common.py -v`
Expected: FAIL, `ModuleNotFoundError: No module named 'mds_common'`

- [ ] **Step 3: Add `"cephfs"` to `pythonpath` in `pyproject.toml`; create `mds_common.py` with the moved code; replace the definitions in `mds-ops-pretty.py` with imports.** Keep docstrings and comments that move. `query_client_ls_live` keeps its OSError/timeout handling and warning text.

- [ ] **Step 4: Update mock targets in `test_mds_ops_pretty.py`** only where a moved function's internals are patched: `NonUtf8OutputTest.test_client_ls` patches `mds_common._parse_client_records` instead of `mop._parse_client_records`. No assertion changes.

- [ ] **Step 5: Run all tests**

Run: `.venv/bin/python -m pytest tests/cephfs -q`
Expected: all pass (62 existing in `test_mds_ops_pretty.py` + 4 new).

- [ ] **Step 6: Check the script still runs in place from another directory**

Run: `echo '[]' > /tmp/empty-client-ls.json && cd /tmp && /home/vbrik/proj/ceph-tools/.venv/bin/python /home/vbrik/proj/ceph-tools/cephfs/mds-ops-pretty.py --json-file /home/vbrik/proj/ceph-tools/tests/cephfs/test-data/mds-stuck-fragmentdir-ceph1/ops-in-flight.json --mds-rank 0 --no-resolve-inodes --client-ls /tmp/empty-client-ls.json 2>&1 | head -3`
Expected: the header row and op rows (ages like `43h9m`), no `ImportError`, no `ceph` command run.

- [ ] **Step 7: Commit**

```bash
git add cephfs/mds_common.py cephfs/mds-ops-pretty.py pyproject.toml tests/cephfs/test_mds_common.py tests/cephfs/test_mds_ops_pretty.py
git commit -m "cephfs: move MDS helpers shared with cephfs-dir-inspect to mds_common"
```

---

### Task 2: Load the dump and the stuck view

**Files:**
- Create: `cephfs/cephfs-dir-inspect` (executable; only the analysis section in this task, plus an empty `main()` guarded by `if __name__ == "__main__"`)
- Create: `tests/cephfs/test_cephfs_dir_inspect.py`

**Interfaces:**
- Produces:
  - `STABLE_LOCK_STATES = frozenset({"sync", "lock", "excl", "mix", "tsyn", "xsyn"})` (17.2.5 `locks.c`: states with no next state)
  - `PINNING_STATES = frozenset({"needsrecover", "purging", "exporting", "exportingcaps", "freezing", "frozen"})`
  - `@dataclass Tree: dir: dict; children: dict[int, dict]` — `children` maps child inode number → inode dict.
  - `load_tree(elements: list[dict], path: str, ino: int | None = None) -> Tree` — the target is the element with a dirfrag whose `path` equals `normalize_path(path)`; raises `ValueError` if none, or if `ino` is given and differs. Children: elements whose `ino` is the `inode` of a dentry in one of the target's dirfrags.
  - `normalize_path(path: str) -> str` — strips trailing `/`; `"/"` → `""`.
  - `@dataclass Pin: name: str; kind: str ("dentry" | "inode"); ino: int | None; auth_pins: int; owners: list[str]; btime: str | None` — `owners == []` means unexplained.
  - `pin_owners(obj: dict) -> list[str]` — `"request"` if `pins.request > 0`; `"<lockname> <state>"` for each `*lock` value that is non-empty and whose `state` is not in `STABLE_LOCK_STATES`; `"state <s>"` for each of `obj["states"]` in `PINNING_STATES`; plus pin names the 17.2.5 source shows belong to scrub/export owners (builder: read `CInode::pin_name`, `CDentry::pin_name`, add them as `"pin <name>"`; keep the list in one constant).
  - `@dataclass StuckFrag: dirfrag: str; states: list[str]; extra_own_pins: int; dentry_pins: int; inode_pins: int; pins: list[Pin]; partial: bool`
  - `stuck_frags(tree: Tree, depth: int) -> list[StuckFrag]` — one per dirfrag with `is_freezing` or `is_frozen`; `extra_own_pins = auth_pins - 1`; `partial = depth == 0`.

- [ ] **Step 1: Write failing tests (fixtures)**

```python
def test_finds_dir_last_element():          # tree-depth1.json, path "/d1/d2/d8/d9/d10/d11/d12"
    t = di.load_tree(json.loads((FIX / "tree-depth1.json").read_text()), "/d1/d2/d8/d9/d10/d11/d12")
    assert t.dir["ino"] == 0x100b4b36d8c and len(t.children) == 8

def test_ino_mismatch_raises():             # same, ino=0x1 → ValueError

def test_root_and_trailing_slash_match():   # synthetic element with dirfrag path "" matches "/" ; "/a/b/" matches "a/b" path "/a/b"

def test_stuck_view_on_fixture():
    [f] = di.stuck_frags(t, depth=1)
    assert f.states == ["auth", "dirty", "complete", "freezingdir"]
    assert (f.extra_own_pins, f.dentry_pins, f.inode_pins) == (0, 0, 4)
    assert sorted(p.name for p in f.pins if not p.owners) == ["f3454", "f3455", "f3507", "f3508"]
    assert not f.partial

def test_neighbours_and_waiting_dentry_not_pins():   # f3453, f3472, f3509, f9959 not in f.pins

def test_depth0_is_partial():               # tree-depth0.json, path "/d1/d2/d3/d4/d5/d6/d7": one StuckFrag for "0x100b4b143ea.001*", partial True, dentry_pins == 0

def test_pin_owners():
    assert di.pin_owners({"pins": {"request": 1}}) == ["request"]
    assert di.pin_owners({"filelock": {"state": "sync->lock"}}) == ["filelock sync->lock"]
    assert di.pin_owners({"filelock": {}, "nestlock": {"state": "lock"}, "states": ["auth"]}) == []
    assert di.pin_owners({"states": ["auth", "needsrecover"]}) == ["state needsrecover"]

def test_child_dir_dentries_not_counted():  # synthetic depth-1 tree: target dir with freezing frag holding dentry "sub" → child dir inode with its own dirfrag whose dentry has auth_pins 1; target's dentry_pins == 0, inode_pins == 0
```

- [ ] **Step 2: Run to verify they fail**

Run: `.venv/bin/python -m pytest tests/cephfs/test_cephfs_dir_inspect.py -v`
Expected: FAIL (script missing / attributes missing)

- [ ] **Step 3: Implement the names in Interfaces in `cephfs/cephfs-dir-inspect`**

- [ ] **Step 4: Run to verify they pass**

Run: `.venv/bin/python -m pytest tests/cephfs/test_cephfs_dir_inspect.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add cephfs/cephfs-dir-inspect tests/cephfs/test_cephfs_dir_inspect.py
git commit -m "cephfs-dir-inspect: find blocking auth pins under freezing dirfrags"
```

---

### Task 3: Ops, caps, locks, writers, placement

**Files:**
- Modify: `cephfs/cephfs-dir-inspect`
- Test: `tests/cephfs/test_cephfs_dir_inspect.py`

**Interfaces:**
- Consumes: `Tree`, `STABLE_LOCK_STATES` (Task 2); `DESC_RE`, `INTERNAL_RE` (Task 1, `mds_common`).
- Produces:
  - `@dataclass Waiting: action: str; flag: str; client: int; age: float`
  - `waiting_requests(ops: dict, ino: int) -> list[Waiting]` — client requests whose description contains `f"#0x{ino:x}/"`.
  - `fragmentdir_ops(ops: dict) -> list[tuple[str, float]]` — `(reqid, age)` for `internal op fragmentdir:<reqid>`.
  - `cap_bits(s: str) -> frozenset[str]` — `"-"` → empty; `p` alone → `"p"`; an uppercase letter starts a group and each following lowercase letter is a bit: `"pAsxFscr"` → `{"p","As","Ax","Fs","Fc","Fr"}`.
  - `@dataclass ClientCaps: inodes: int; revoking: list[tuple[str, frozenset[str]]]; wanted: int` — revoking = `(name, issued − pending)` where non-empty.
  - `caps_by_client(tree: Tree) -> dict[int, ClientCaps]` — over the dir inode and its children; name is the dentry name (dir itself shown as `.`).
  - `transitional_locks(tree: Tree) -> list[tuple[str, str, str, list[int]]]` — `(name, lockname, state, gather_set ranks)` for non-stable locks.
  - `writers(tree: Tree) -> dict[int, list[str]]` — client → names, from `client_ranges[].client` or `Fw`/`Fb` in issued caps.
  - `placement(tree: Tree) -> dict` with keys `export_pin`, `ephemeral_distributed`, `ephemeral_random`, `dirfrags: list[{"dirfrag", "dir_auth", "replicas": list[int], "dentries": int}]`.

- [ ] **Step 1: Write failing tests**

```python
def test_waiting_requests_on_fixture():      # ops-in-flight.json, ino 0x100b4b36d8c
    w = di.waiting_requests(ops, 0x100b4b36d8c)
    assert sorted(x.action for x in w) == ["create", "create", "lookup", "lookup"]  # f10069, f0000 creates; f9959 lookups
    assert {x.client for x in w} == {881111256, 955284526, 1073945355, 1054131085}

def test_fragmentdir_ops():
    assert [r for r, _ in di.fragmentdir_ops(ops)] == ["mds.0:2", "mds.0:3"]   # order as in the dump; adjust to sorted if the dump differs

def test_cap_bits():
    assert di.cap_bits("pAsLsXsFscr") == {"p","As","Ls","Xs","Fs","Fc","Fr"}
    assert di.cap_bits("pAsxLsXsxFsxcrwb") >= {"Ax","Xx","Fx","Fw","Fb"}
    assert di.cap_bits("-") == frozenset()

def test_revoking_and_transitional_lock():   # copy one fixture child inode; set client_caps[0] issued "pAsLsXsFscr", pending "pAsLsXsFs"; filelock {"state": "sync->lock", "gather_set": []}
    assert caps[cid].revoking == [("f3453", frozenset({"Fc", "Fr"}))]
    assert di.transitional_locks(t) == [("f3453", "filelock", "sync->lock", [])]

def test_writers_from_ranges_and_caps():     # one child with client_ranges [{"client": 7, ...}], another with issued containing Fw for client 8 → {7: [...], 8: [...]}

def test_fixture_has_no_revokes_or_writers(): # tree-depth1.json: all revoking lists empty, writers == {}
```

- [ ] **Step 2: Run to verify they fail** — `.venv/bin/python -m pytest tests/cephfs/test_cephfs_dir_inspect.py -v`, expected FAIL on the new tests.

- [ ] **Step 3: Implement the names in Interfaces**

- [ ] **Step 4: Run to verify they pass** — same command, expected PASS. If `test_waiting_requests_on_fixture`'s counts differ from the fixture, the fixture is right: check `ops-in-flight.json` and fix the expectation, noting it in the commit message.

- [ ] **Step 5: Commit** — `git commit -am "cephfs-dir-inspect: waiting requests, caps, locks, writers, placement"` (add the files explicitly if new).

---

### Task 4: Text report

**Files:**
- Modify: `cephfs/cephfs-dir-inspect`
- Test: `tests/cephfs/test_cephfs_dir_inspect.py`

**Interfaces:**
- Consumes: everything from Tasks 2–3; `mds_common.fmt_dur` (Task 1) for ages.
- Produces:
  - `SECTIONS = ("stuck", "caps", "writers", "placement", "clients")`
  - `compress_names(names: list[str]) -> str` — sorts; names that share a prefix and have consecutive trailing numbers collapse to `first…last`; groups joined by `", "`. `["f3454","f3455","f3507","f3508"]` → `"f3454…f3455, f3507…f3508"`; a single name stays as is.
  - `@dataclass Estimate: frags: int; entries: int; bound: bool; est_bytes: int` (filled in by Task 5)
  - `@dataclass Report: path: str; ino: int; rank: str; depth: int; estimate: Estimate | None; tree: Tree; ops: dict | None; hosts: dict[int, str]`
  - `render(report: Report, sections: tuple[str, ...]) -> str`
  - Layout per the spec's Output section: header line `"<path> (0x<ino>)  rank <rank>  <n> dirfrag(s)  [≤]<entries> entries  ~<MB> MB (depth <d>)"`, then one block per section; an empty section prints `"none"`; depth 0 adds `"(depth 0: pins on child inodes not visible)"` under STUCK; unexplained pins show `compress_names` and the `btime` range; fragmentdir ops are listed as `"fragmentdir ops on rank <r>: <reqid> <age>, ..."`.

- [ ] **Step 1: Write failing tests**

```python
def test_compress_names():
    assert di.compress_names(["f3455","f3454","f3508","f3507"]) == "f3454…f3455, f3507…f3508"
    assert di.compress_names([".ignore"]) == ".ignore"

def test_render_fixture_stuck_section():     # Report from tree-depth1.json + ops-in-flight.json, hosts {} → raw ids shown
    out = di.render(report, di.SECTIONS)
    assert "STUCK" in out and "unexplained: 4" in out and "f3454…f3455, f3507…f3508" in out
    assert "2026-12-16 21:16:05" in out           # btime range start
    assert "fragmentdir ops on rank" in out and "mds.0:3" in out
    assert "leaked" not in out.lower()

def test_render_empty_sections_say_none():    # fixture → CAPS revoking none, WRITERS none

def test_render_depth0_partial_note():
```

- [ ] **Step 2: Run, expect FAIL.** `.venv/bin/python -m pytest tests/cephfs/test_cephfs_dir_inspect.py -v`
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS.** Then print the fixture report once (`python -c` or a throwaway test with `-s`) and compare it by eye with the spec's Output example.
- [ ] **Step 5: Commit** — `"cephfs-dir-inspect: text report"`.

---

### Task 5: Owning rank and size check

**Files:**
- Modify: `cephfs/cephfs-dir-inspect`
- Test: `tests/cephfs/test_cephfs_dir_inspect.py`

**Interfaces:**
- Consumes: `mds_tell` (Task 1); `Estimate` (Task 4).
- Produces:
  - `owning_rank(subtrees: dict[int, list[dict]], path: str) -> int` — among entries with `is_auth`, the deepest `dir.path` that is a component-wise prefix of `normalize_path(path)` (`""` prefixes everything). Raises `ValueError("dirfrags of <path> are auth on ranks [..]; pass --rank")` when entries for the path itself are auth on more than one rank.
  - `frag_object(ino: int, frag: dict) -> str` — `f"{ino:x}.{frag['bits']:02x}{frag['value']:06x}"`.
  - `read_fnodes(pool: str, objects: list[str]) -> list[dict]` — per object: `rados -p <pool> getomapheader <obj> <tmpfile>` then `ceph-dencoder type fnode_t import <tmpfile> decode dump_json`; run in a `ThreadPoolExecutor` (8 workers); each with `LOOKUP_TIMEOUT`; any failure raises `RuntimeError` naming the object.
  - `estimate(fnodes: list[dict], depth: int) -> Estimate` — `entries = Σ(fragstat.num_files + fragstat.num_subdirs)`; if `depth == 1` and `Σ num_subdirs > 0`: `entries = Σ(rstat.rfiles + rstat.rsubdirs)`, `bound = True`; `est_bytes = entries × (2000 if depth == 0 else 6500)`.
  - `check_size(rank_target: str, path: str, ino: int, pool: str, depth: int, max_entries: int) -> Estimate` — `dirfrag ls <path>` via `mds_tell(fatal=True)`, then `read_fnodes`, `estimate`; if `entries > max_entries`, print to stderr `"refusing: <path> has [≤]<entries> entries (~<MB> MB at depth <d>), over --max-entries <n>; raise it to dump anyway"` and `sys.exit(3)`.

- [ ] **Step 1: Write failing tests**

```python
def test_frag_object():
    assert di.frag_object(0x100b4b143ea, {"value": 14680064, "bits": 3}) == "100b4b143ea.03e00000"
    assert di.frag_object(0x100b4b36d8c, {"value": 0, "bits": 0}) == "100b4b36d8c.00000000"

def test_owning_rank_deepest_prefix():       # rank 0 auth "", rank 1 auth "/a/b", rank 2 auth "/a/bc"
    assert di.owning_rank(st, "/a/b/x") == 1
    assert di.owning_rank(st, "/a/bc") == 2
    assert di.owning_rank(st, "/z") == 0

def test_owning_rank_split_dir_raises():     # "/a" auth on ranks 1 and 2 → ValueError mentioning --rank

def test_estimate_files_only():              # fnode from the evidence: num_files 9925, num_subdirs 0 → Estimate(1, 9925, False, 9925*6500)

def test_estimate_subdirs_uses_bound():      # num_subdirs 2, rstat rfiles 50000 rsubdirs 10 → entries 50010, bound True

def test_over_limit_never_dumps():           # patch mds_tell: "dirfrag ls" → [{"value":0,"bits":0}]; read_fnodes → [fnode with 30000 files]
    with pytest.raises(SystemExit) as e:
        di.check_size("default:0", "/d", 0x10, "meta", 1, 20000)
    assert e.value.code == 3
    assert not any(c.args[1][:2] == ["dump", "tree"] for c in mds_tell.call_args_list)

def test_dirfrag_ls_failure_aborts():         # mds_tell(fatal=True) raises SystemExit(1) → propagates; read_fnodes not called
```

- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS.**
- [ ] **Step 5: Commit** — `"cephfs-dir-inspect: owning rank and size check before any dump"`.

---

### Task 6: Path → inode through the metadata pool

**Files:**
- Modify: `cephfs/cephfs-dir-inspect`
- Test: `tests/cephfs/test_cephfs_dir_inspect.py`

**Interfaces:**
- Consumes: `mds_tell` (Task 1); `frag_object`, `normalize_path` (Tasks 2, 5).
- Produces:
  - `dentry_ino(value: bytes) -> int` — reads the inode number from a dentry's omap value without `ceph-dencoder` (the local one can't decode 17.2.5 records). Layout (spec, Evidence):

```python
marker = value[8]                      # after the 8-byte snapid
o = 9
if marker == ord("i"):
    version = value[o]; o += 6         # dentry envelope: version, compat, u32 len
    if version >= 2:
        o += 4 + int.from_bytes(value[o:o + 4], "little")   # alternate_name
    o += 6                             # InodeStore envelope
elif marker != ord("I"):
    raise ValueError(f"not a primary dentry (marker {chr(marker)!r}): a hard link?")
o += 6                                 # inode_t envelope
return int.from_bytes(value[o:o + 8], "little")
```

  - `path_to_ino(path: str, pool: str, rank_target: str) -> int` — from `0x1`, per component of `normalize_path(path)`: `mds_tell(rank_target, ["dirfrag", "ls", <parent path or "/">], fatal=True)`; for each frag, `rados -p <pool> getomapval <frag_object(parent, frag)> <name>_head <tmpfile>` (`_run_lookup`, `LOOKUP_TIMEOUT`) until one succeeds; `dentry_ino` on its bytes. No frag has the key → exit 1: `"<path>: no entry for <name> in the metadata pool (not written out yet?); pass the inode number instead"`. `ValueError` from `dentry_ino` → exit 1 with its message. `"/"` → `0x1` with no calls.

- [ ] **Step 1: Write failing tests**

```python
def _entry(ino, marker=b"i", alt=b"", version=2):
    inode = bytes([17, 6]) + (100).to_bytes(4, "little") + ino.to_bytes(8, "little") + b"\0" * 92
    store = bytes([6, 4]) + len(inode).to_bytes(4, "little") + inode
    if marker == b"I":
        return (5).to_bytes(8, "little") + b"I" + inode
    body = (len(alt).to_bytes(4, "little") + alt if version >= 2 else b"") + store
    return (5).to_bytes(8, "little") + b"i" + bytes([version, 1]) + len(body).to_bytes(4, "little") + body

def test_dentry_ino_new_format():           # matches the verified real layout: ino at byte 31
    v = _entry(0x100b4b143ea)
    assert v.index((0x100b4b143ea).to_bytes(8, "little")) == 31
    assert di.dentry_ino(v) == 0x100b4b143ea

def test_dentry_ino_alternate_name_and_old_format():
    assert di.dentry_ino(_entry(0x10, alt=b"xyz")) == 0x10
    assert di.dentry_ino(_entry(0x10, version=1)) == 0x10
    assert di.dentry_ino(_entry(0x10, marker=b"I")) == 0x10

def test_dentry_ino_hard_link_rejected():   # marker b"l" → ValueError mentioning "hard link"

def test_path_to_ino_walks_fragmented_parent():   # mds_tell("dirfrag ls"): "/" → [{"value":0,"bits":0}], "/a" → two frags;
    # getomapval fake: "1.00000000 a_head" → _entry(0x20); "20.01000000 b_head" missing, "20.01800000 b_head" → _entry(0x30)
    assert di.path_to_ino("/a/b", "meta", "default:0") == 0x30

def test_path_to_ino_missing_entry_exits_1():
def test_root_is_one_without_calls():
```

- [ ] **Step 2: Run, expect FAIL.** `.venv/bin/python -m pytest tests/cephfs/test_cephfs_dir_inspect.py -v`
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS.**
- [ ] **Step 5: Commit** — `"cephfs-dir-inspect: path to inode through the metadata pool"`.

---

### Task 7: Capture, save/load, CLI, README

**Files:**
- Modify: `cephfs/cephfs-dir-inspect`, `README.md`
- Test: `tests/cephfs/test_cephfs_dir_inspect.py`

**Interfaces:**
- Consumes: all earlier tasks (`path_to_ino` from Task 6); `_rados_inode_path`, `get_active_ranks`, `query_client_ls_live`, `mds_tell` (Task 1).
- Produces:
  - `fs_info(fs: str | None) -> tuple[str, str]` — `(fs name, metadata pool name)` from `ceph fs ls --format=json`; with `fs=None` and more than one filesystem, exit 1 `"several filesystems; pass --fs"`.
  - `resolve_dir(arg: str, meta_pool: str) -> tuple[str, int | None]` — `0x…` → `(path from _rados_inode_path, ino)`; a path not starting with `/`, or a backtrace that is missing or under `~mds`, exits 1. A path argument → `(path, None)`.
  - `capture(args) -> Report` — pipeline steps 1–8 of the spec, in order: resolve, owning rank (unless `--rank`), `path_to_ino` when the argument was a path, `check_size`, `ops` (fatal=False: a missing ops dump still yields a report, with "ops unavailable" in STUCK), `dump tree <path> <depth>` (fatal=True), `load_tree` (ValueError → exit 1 with its message), hosts via `query_client_ls_live(target, client_id=…)` for each client that `render` will show (failures → raw id).
  - `save(report, dir: Path)` / `load(dir: Path) -> Report` — files `tree.json`, `ops.json`, `clients.json`, `meta.json` (`path, ino, rank, depth, fs, estimate, captured_at`); `load` runs no subprocess.
  - `main(argv: list[str] | None = None) -> int` — argparse per the spec's CLI section (`DIR` and `--from` mutually exclusive; `--depth` choices `0,1`, default 1; `--max-entries` default 20000; `--sections` comma list validated against `SECTIONS`); `--help` epilog holds the spec's four Limitations lines.

- [ ] **Step 1: Write failing tests**

```python
def test_save_then_from_same_report(tmp_path):   # build Report from fixtures, save, load; render() equal; subprocess.run patched to fail if called during load

def test_dump_timeout_exits_1(capsys):           # patch: fs_info, owning rank, check_size ok; mds_tell for ["dump","tree",...] → SystemExit(1) as mds_tell(fatal=True) does → main returns/raises exit 1, stderr names "dump tree"

def test_dump_always_has_depth():                # capture with --depth default: the dump call args == ["dump", "tree", path, "1"]

def test_inode_arg_resolves_and_verifies():      # "0x100b4b36d8c" → _rados_inode_path patched to "/d1/d2/d8/d9/d10/d11/d12"; dump returns tree-depth1.json → ok; with backtrace path of another dir whose dump has a different ino → exit 1 "does not match"

def test_sections_flag_validated():              # --sections stuck,bogus → exit 2

def test_from_and_dir_mutually_exclusive():      # exit 2
```

- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement; `chmod +x cephfs/cephfs-dir-inspect`.**
- [ ] **Step 4: Run the whole suite** — `.venv/bin/python -m pytest tests/cephfs -q`, expected all PASS.
- [ ] **Step 5: README.** Add under the CephFS tools list, after `mds-ops-pretty.py`:
  `- **`cephfs/cephfs-dir-inspect`**: Why a directory is stuck: unexplained auth pins blocking a dirfrag freeze, caps being revoked, transitional locks, writers. Takes one `dump tree` on the owning rank, refusing directories over `--max-entries` (default 20000): the dump runs under the MDS lock.`
- [ ] **Step 6: Offline smoke run** — `./cephfs/cephfs-dir-inspect --from <tmp dir saved in test_save_then_from_same_report>` prints the report; `./cephfs/cephfs-dir-inspect --help` shows the limitations.
- [ ] **Step 7: Commit** — `"cephfs-dir-inspect: capture, save/load and CLI"`.

---

## Live check (after Task 7, with the user)

Not automated: run `cephfs/cephfs-dir-inspect <some small, healthy directory>` against ceph1, once by path and once by inode, and confirm both resolve to the same inode, the rank, the estimate and an empty STUCK section, and that `--max-entries 10` refuses it with exit 3. Ask the user before running anything against the cluster.
