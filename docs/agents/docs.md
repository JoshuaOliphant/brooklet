# Docs

The code is the source of truth. Docs hold only what the code can't say, and live in the core
docs below. Anything else in markdown is a candidate for `compost:prune`.

## Core docs

| Doc | Holds |
|---|---|
| `README.md` | What the project is, why it exists, how to install and run it |
| `CLAUDE.md` | How to work here: commands, conventions, gates |
| `.claude/rules/` | The same, loaded only when matching files are touched |
| `docs/decisions/` | Why decisions were made (`DEC-NNN`); records, never edited to match the code |
| `docs/agents/` | How the compost skills work in this repo |
| `CHANGELOG.md` | What changed, release by release |

Core patterns beyond the defaults, one per line:

```
.claude/rules/*.md
docs/decisions/*.md
```

## Not documentation

Product, not prose about it: never pruned, never scanned. One pattern per line:

```
.beads/**
.sdlc/**
```

## Before writing something down

Put it in the first place that holds it: a name, a type or a check, a test, a comment where the
code lives (why, never what), and only then a core doc. Don't add a markdown file outside the core
docs; if one is truly needed, add its pattern above in the same change.

When docs and code disagree, the code is the likely truth: run `compost:prune`.
