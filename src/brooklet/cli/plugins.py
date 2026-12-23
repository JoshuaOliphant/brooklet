# ABOUTME: Plugin system for brooklet CLI — hookspec definitions and plugin manager
# ABOUTME: Uses pluggy for discovery of built-in and third-party command plugins

from __future__ import annotations

import sys
from importlib.metadata import entry_points

import pluggy

hookspec = pluggy.HookspecMarker("brooklet")
hookimpl = pluggy.HookimplMarker("brooklet")


class BrookletSpec:
    @hookspec
    def brooklet_commands(self, cli) -> None:
        """Register subcommands on the brooklet Typer app."""


_pm: pluggy.PluginManager | None = None


def warn_plugin_failed(name: str, error: Exception) -> None:
    """Report on stderr a plugin that could not be loaded."""
    print(
        f"Warning: failed to load plugin {name!r}: {type(error).__name__}: {error}",
        file=sys.stderr,
    )


def get_plugin_manager() -> pluggy.PluginManager:
    """Return the singleton plugin manager, creating it on first call.

    A third-party entry point that fails to load is reported and skipped.
    """
    global _pm
    if _pm is not None:
        return _pm
    _pm = pluggy.PluginManager("brooklet")
    _pm.add_hookspecs(BrookletSpec)
    from brooklet.contrib.claude_analytics import ScoutPlugin
    from brooklet.contrib.otel_consumer import OtelPlugin
    from brooklet.contrib.pytest_analytics import PytestPlugin

    _pm.register(ScoutPlugin(), name="ScoutPlugin")
    _pm.register(PytestPlugin(), name="PytestPlugin")
    _pm.register(OtelPlugin(), name="OtelPlugin")
    for name in sorted(entry_points(group="brooklet").names):
        try:
            _pm.load_setuptools_entrypoints("brooklet", name=name)
        except Exception as e:
            warn_plugin_failed(name, e)
    return _pm


def reset_plugin_manager() -> None:
    """Reset the singleton plugin manager. Used by tests to avoid state leaks."""
    global _pm
    _pm = None
