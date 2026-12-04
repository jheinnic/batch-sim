# BSIM-139 — Jira ledger reconciliation

**Type:** Task | **Priority:** Low | **Status:** Done (applied during the /epics close-out)

**Description:**
The Jira directory had drifted from the code and commit history. This story records the
reconciliation. It belongs to no epic.

**Findings and fixes:**
- **Duplicate ticket numbers.** BSIM-91 appeared in both E16 and E18; BSIM-92, 93 and 94
  each appeared in both E14 and E18. The code uses 91–94 in the E18 (storage) sense, and
  the README ranges agree, so E18 keeps them and the others were renumbered:

  | Was | Epic | Title | Now |
  |-----|------|-------|-----|
  | BSIM-91 | E16 | Policy: document 24 h cycling and add multi-interval window support | BSIM-124 |
  | BSIM-92 | E14 | Schema: discriminated union for Pareto vs bin sizing model | BSIM-140 |
  | BSIM-93 | E14 | Schema + sampler: per-bin workhorse stage definitions | BSIM-141 |
  | BSIM-94 | E14 | K8S scheduler: configurable memory reservation fraction below workhorse hard limit | BSIM-142 |

  BSIM-124 was the only number with no trace in the commit history; the others were
  placed past the E24/E25/E26 range. E14's internal cross-references were updated.
- **Missing records.** BSIM-67, 97, 98, 99 and 125 each have commits but no record.
  Standalone records were reconstructed from the commit history and are linked from the
  related epics. They are marked as reconstructed; descriptions are limited to what the
  commits and diffs show. No file or commit mentions BSIM-124 beyond the renumbered
  ticket now using it.
- **Stale E12 statuses.** BSIM-61, 62 and 63 are marked Done (commits `f124818`,
  `d8cf7c2`, `b076b10`). BSIM-64 has no commit referencing it and BSIM-65 only appears
  in a combined decomposition-signal commit, so both remain To Do pending review.
- **README.** The E24 row now reads BSIM-126 – BSIM-130; ranges for E2, E5, E6, E14,
  E15, E16 and E20 include the added or renumbered tickets; E25 and E26 rows were
  added; a "Standalone stories" section was added.
- **Convention.** Going forward each story is a standalone file, with its epic
  referencing it. Migrating the existing sections is BSIM-144.

**Acceptance Criteria:**
- No ticket number appears as a heading in more than one file
- Every number from 1 to the highest used appears exactly once or is listed as an
  intentional gap
- The README epic ranges and "Standalone stories" section match the files on disk
- Each retroactive record names the commits it was reconstructed from
