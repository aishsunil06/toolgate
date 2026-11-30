"""The shape of a provider call, independent of which provider it is."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from toolgate.retry import Outcome

_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")


@dataclass(frozen=True, slots=True)
class ProviderResponse:
    status_code: int | None
    body: dict[str, Any] | None
    outcome: Outcome
    error: str | None
    retry_after: float | None
    duration_ms: int


def render_path(template: str, args: dict[str, Any]) -> str:
    """Substitute {name} placeholders from args.

    A value carrying a slash or a dot-dot would let a caller reach a path
    the tool does not describe, so the substitution rejects it rather than
    escaping it: a tool's path template is a contract, not a suggestion.
    """

    def sub(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in args:
            raise ValueError(f"path template requires argument {name!r}")
        value = str(args[name])
        if "/" in value or ".." in value or value.strip() == "":
            raise ValueError(f"illegal value for path argument {name!r}: {value!r}")
        return value

    return _PLACEHOLDER.sub(sub, template)


def path_argument_names(template: str) -> set[str]:
    return {m.group(1) for m in _PLACEHOLDER.finditer(template)}
