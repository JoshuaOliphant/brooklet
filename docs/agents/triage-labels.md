# Triage Labels

The skills speak in terms of five canonical triage roles. This file maps those
roles to the actual label strings used in this repo's issue tracker (GitHub —
see `issue-tracker.md`).

| Label in mattpocock/skills | Label in our tracker | Meaning                                  |
| -------------------------- | -------------------- | ---------------------------------------- |
| `needs-triage`             | `needs-triage`       | Maintainer needs to evaluate this issue  |
| `needs-info`               | `needs-info`         | Waiting on reporter for more information |
| `ready-for-agent`          | `ready-for-agent`    | Fully specified, ready for an AFK agent  |
| `ready-for-human`          | `ready-for-human`    | Requires human implementation            |
| `wontfix`                  | `wontfix`            | Will not be actioned                     |

When a skill mentions a role (e.g. "apply the AFK-ready triage label"), use the
corresponding label string from this table.

## Four of these do not exist on GitHub yet

`wontfix` comes with GitHub's default label set. Create `needs-triage`,
`needs-info`, `ready-for-agent` and `ready-for-human` on first
use:

```bash
gh label create needs-triage --description "Maintainer needs to evaluate this issue"
```

Create the label before using it: `gh issue create --label` fails on a missing one.

These are orthogonal to the kind label and the `**Priority:**` body line, which
every issue still needs — see `issue-tracker.md`. A triaged bug carries `bug`, a
triage role, and a priority line.

Edit the right-hand column to match whatever vocabulary you actually use.
