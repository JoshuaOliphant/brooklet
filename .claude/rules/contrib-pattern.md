---
paths:
  - "src/brooklet/contrib/**/*.py"
---

## Contrib Adapter Conventions

Contrib adapters follow the **3-layer pattern**:
1. **Parsing** — Extract structured data from raw JSONL
2. **Consumer integration** — Wire into brooklet's consume/produce pipeline.
   For `--output` mode (mirror parsed stats into a topic), use the shared
   `contrib/topic_tee.py:tee_to_topic()` passthrough sink rather than hand-rolling
   a produce-and-warn generator.
3. **CLI** — Provide typer subcommands (`scan`, or one per signal as in otel). For
   `--stream-dir`, use `contrib/cli_options.py:StreamDirOption` if the adapter has
   `--output`, or `StreamDirOptionFollowOnly` if it does not, rather than retyping
   the `Annotated[Path | None, typer.Option(...)]` shape.

See existing adapters for reference:
- `contrib/claude_analytics.py` — Claude Code session analytics (`brooklet scout scan`)
- `contrib/pytest_analytics.py` — pytest-reportlog analytics (`brooklet pytest scan`)
- `contrib/otel_consumer.py` — OTLP telemetry (`brooklet otel traces|metrics|logs`)

Use `/autonomous-sdlc:bdd-spec` to write acceptance criteria before starting new adapters.
