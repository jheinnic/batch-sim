# BSIM-144 — Migrate existing epic stories to per-story files

**Type:** Task | **Priority:** Low | **Status:** To Do
**Depends on:** BSIM-139

**Description:**
Stories created before this convention live as `## BSIM-N — Title` sections inside
their epic files (about 120 of them across the epic files). The target layout, already
used for BSIM-131 to BSIM-138, BSIM-143 and the reconstructed records, is one
`bsim_<n>_<slug>.md` file per story, with the epic file holding the framing and a linked
list of its stories.

This is mechanical but touches every epic file and a number of cross-references, so it
is ticketed on its own and deliberately deferred.

**Acceptance Criteria:**
- Every `## BSIM-N` section in an `epic_E*.md` file becomes `bsim_<n>_<slug>.md`, with
  its text, status, and dependency lines preserved verbatim
- Each epic file keeps its framing text and replaces the sections with a linked story
  list
- Cross-references between stories and epics resolve to the new files
- The renumbered tickets from BSIM-139 (124, 140, 141, 142) are migrated the same way
- A script verifies that every ticket number appears as exactly one file and that all
  relative links resolve
- README "Standalone stories" section is replaced by a single story index
