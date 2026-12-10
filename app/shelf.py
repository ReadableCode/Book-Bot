"""Read book spines off a shelf photo with Claude.

The call goes through the Claude Agent SDK, which drives the Claude Code
CLI bundled in its wheel. That CLI authenticates with the host's Claude
subscription (CLAUDE_CODE_OAUTH_TOKEN, minted once with
`claude setup-token`), so reading shelves needs no API account. Every
Claude Code extra is switched off: no tools, no settings files, no MCP
servers, no saved session, and a short system prompt of our own, so a
request is one vision turn.

The model answers with one JSON object per line, left to right along the
shelf. Lines are yielded as soon as they finish streaming, so the caller
can start the catalog lookup for book one while Claude is still reading
book ten.
"""

import json
import os
import tempfile
from collections.abc import AsyncIterator

from claude_agent_sdk import ClaudeAgentOptions, ResultMessage, StreamEvent, SystemMessage, query

from . import config

SYSTEM_PROMPT = """\
You read book spines in photos of bookshelves for a home library app.

List every book whose spine is visible, in shelf order: left to right. If
the books lie in a horizontal stack, go top to bottom. Include books whose
spine is only partly readable.

Output one JSON object per line and nothing else: no prose, no code fences,
no numbering. Each object has these keys:
  "title":  the title as printed, with normal capitalization (a series name
            alone is not a title; use the book's own title when both show)
  "author": the author as printed, or null when the spine has none
  "confidence": "high" when you can read the title clearly, "low" when you
            are guessing from fragments, a logo or the cover design
  "spine":  a short note on what the spine looks like ("red cloth, gold
            letters"), so a person can find it on the shelf

Spine text often runs top-to-bottom or bottom-to-top; read it either way.
Never skip a book because it is hard to read: give your best guess with
"confidence": "low", or "title": null when nothing is legible. Do not
invent books that are not in the photo, and do not list the same spine
twice."""

USER_PROMPT = "Read every spine on this shelf, left to right."

# Subscription only, on purpose: any of these makes Claude Code bill per
# token (an API key or bearer token wins over CLAUDE_CODE_OAUTH_TOKEN; the
# others route to a cloud provider or a proxy). The SDK hands the CLI this
# process's whole environment, so the guard refuses to start instead of
# hoping none of them is ever set. Delete this list to allow API billing.
API_BILLING_ENV = (
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
    "CLAUDE_CODE_USE_FOUNDRY",
)


class ShelfError(RuntimeError):
    """Claude could not read the photo (sign-in, quota, refusal, ...)."""


def check_subscription_only() -> None:
    """Refuse to call Claude when the environment would bill the API."""
    found = [name for name in API_BILLING_ENV if os.environ.get(name)]
    if found:
        raise ShelfError(f"{', '.join(found)} is set, which would bill the API instead of the "
                         "Claude subscription; shelf photos refuse to run that way")


def _options(cwd: str) -> ClaudeAgentOptions:
    return ClaudeAgentOptions(
        model=config.SHELF_MODEL,
        effort=config.SHELF_EFFORT,
        system_prompt=SYSTEM_PROMPT,
        tools=[],
        setting_sources=[],
        strict_mcp_config=True,
        max_turns=1,
        include_partial_messages=True,
        cwd=cwd,
        extra_args={"no-session-persistence": None},
    )


async def _prompt(image_b64: str, media_type: str):
    yield {
        "type": "user",
        "message": {
            "role": "user",
            "content": [
                {"type": "image",
                 "source": {"type": "base64", "media_type": media_type, "data": image_b64}},
                {"type": "text", "text": USER_PROMPT},
            ],
        },
        "parent_tool_use_id": None,
    }


def parse_line(line: str) -> dict | None:
    """One streamed output line → a spine dict, or None for anything that
    isn't a spine object (blank lines, a stray code fence)."""
    line = line.strip().rstrip(",")
    if not line.startswith("{"):
        return None
    try:
        item = json.loads(line)
    except ValueError:
        return None
    if not isinstance(item, dict):
        return None
    title = item.get("title")
    author = item.get("author")
    return {
        "title": title.strip() if isinstance(title, str) and title.strip() else None,
        "author": author.strip() if isinstance(author, str) and author.strip() else None,
        "confidence": "low" if item.get("confidence") == "low" else "high",
        "spine": item.get("spine") if isinstance(item.get("spine"), str) else None,
    }


async def read_spines(image_b64: str, media_type: str) -> AsyncIterator[dict]:
    """Yield spines in shelf order as Claude reads them."""
    check_subscription_only()
    buffer = ""
    streamed = False
    result = None
    # an empty working directory: the CLI never sees the app's files
    with tempfile.TemporaryDirectory(prefix="shelf-") as cwd:
        async for message in query(prompt=_prompt(image_b64, media_type), options=_options(cwd)):
            if isinstance(message, SystemMessage) and message.subtype == "init":
                # second tripwire: the CLI's own report of its credentials.
                # "none" means a claude.ai sign-in; anything else is an API
                # key it found somewhere the env check can't see.
                source = message.data.get("apiKeySource")
                if source != "none":
                    raise ShelfError(f"claude is using an API key ({source}), not the subscription; refusing")
            elif isinstance(message, StreamEvent):
                event = message.event
                delta = event.get("delta") or {}
                if event.get("type") == "content_block_delta" and delta.get("type") == "text_delta":
                    streamed = True
                    buffer += delta.get("text", "")
                    while "\n" in buffer:
                        line, buffer = buffer.split("\n", 1)
                        spine = parse_line(line)
                        if spine:
                            yield spine
            elif isinstance(message, ResultMessage):
                result = message
    if result is None:
        raise ShelfError("claude returned no result")
    if result.is_error:
        raise ShelfError(result.result or result.subtype or "claude could not read the photo")
    # no partial events (older CLI): the whole answer arrives in the result
    tail = buffer if streamed else (result.result or "")
    for line in tail.split("\n"):
        spine = parse_line(line)
        if spine:
            yield spine
