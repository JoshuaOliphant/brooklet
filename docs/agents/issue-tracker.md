# Issue tracker: GitHub

Issues for this repo live on **GitHub**, at
https://github.com/JoshuaOliphant/brooklet/issues.

Use the `gh` CLI, or the GitHub MCP tools when `gh` is unavailable (it is absent
in Claude Code web/remote containers, which have the MCP tools instead).

```bash
gh issue list                                  # open work
gh issue list --state all
gh issue view 23
gh issue create --title "..." --body "..." --label bug
gh issue comment 23 --body "..."
gh issue close 23 --comment "fixed in abc1234"
gh label list
```

## Conventions

### Labels and priority

This repo carries GitHub's default label set (`bug`, `enhancement`,
`documentation`, `good first issue`, …). It has **no priority labels and no
`type:` labels**.

So: label the kind, and put priority in the body as a `**Priority:** P2` line
near the top. If you would rather have real priority labels, create `P1`–`P4`
once with `gh label create` and update this file.

### Ordering and structure

GitHub models relationships. Use them:

- `Blocked by #7` in the body — GitHub renders it as a cross-reference.
- Task lists (`- [ ] #12`) for breakdown.
- Sub-issues where a parent genuinely has children.

Nothing enforces blocking; it is a reading convention.

### Bodies must stand alone

An issue body is read by someone with no session history. Cite concrete
`file.py:line` references so it can be acted on cold.

### Open before working

Open an issue before starting non-trivial work, and cite its number in the
commit message.

## Pull requests as a triage surface

**PRs as a request surface: no.** _(Set to `yes` if this repo treats external PRs as feature requests; `/triage` reads this flag.)_

## When a skill says "publish to the issue tracker"

Create a GitHub issue with `gh issue create`, labelled by kind, with a
`**Priority:**` line in the body.

## When a skill says "fetch the relevant ticket"

Run `gh issue view <number>`.

## Wayfinding operations

Used by `/wayfinder`.

- **Map**: a single issue labelled `wayfinder:map`, holding the Notes /
  Decisions-so-far / Fog body.
- **Child ticket**: a normal issue linked from a task list in the map's body, or
  a real sub-issue. Put `Part of #<map>` as the first line. Type goes in a
  `wayfinder:<type>` label (`research`/`prototype`/`grilling`/`task`).
- **Blocking**: a `Blocked by: #<n>, #<n>` line at the top of the child body. A
  ticket is unblocked when every issue it names is closed.
- **Frontier query**: `gh issue list` the open issues, keep those whose body
  names the map, drop any with an unclosed blocker or a `Claimed by:` line;
  first in map order wins.
- **Claim**: assign yourself (`gh issue edit <n> --add-assignee @me`) — GitHub
  has a real assignee field, so a `Claimed by:` comment is no longer needed.
- **Resolve**: comment the answer, then close, then append a context pointer to
  the map's Decisions-so-far.

The `wayfinder:*` labels do not exist yet; create them on first use.
