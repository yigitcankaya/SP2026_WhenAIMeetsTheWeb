from __future__ import annotations

import re
import string

import requests
from bs4 import BeautifulSoup, Comment, NavigableString


# --- Config -----------------------------------------------------------------

_WHITESPACE_RE = re.compile(r"\s+")
_SKIP_TAGS = {
    "script",
    "style",
    "noscript",
    "template",
    "iframe",
    "canvas",
    "svg",
    "math",
    "link",
    "meta",
    "head",
}

# Classes we consider generic/non-informative.
_GENERIC_CLASS_WORDS = {
    "container",
    "row",
    "col",
    "column",
    "cols",
    "grid",
    "wrapper",
    "wrap",
    "content",
    "main",
    "section",
    "box",
    "card",
    "inner",
    "outer",
    "item",
    "list",
    "group",
    "module",
    "block",
    "panel",
    "area",
    "body",
    "text",
    "title",
    "subtitle",
    "header",
    "footer",
    "nav",
    "menu",
    "btn",
    "button",
    "link",
    "icon",
    "img",
    "image",
    "picture",
}

# Semantic tags to prioritize in compact mode.
_SEMANTIC_TAGS = {
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "p",
    "li",
    "a",
    "article",
    "section",
    "nav",
    "header",
    "footer",
    "main",
    "aside",
    "figure",
    "figcaption",
    "time",
    "address",
}


# --- Utilities --------------------------------------------------------------

def normalize_space(s: str) -> str:
    return _WHITESPACE_RE.sub(" ", s).strip()


def element_hidden(tag) -> bool:
    if not hasattr(tag, "attrs"):
        return False
    if tag.has_attr("hidden"):
        return True
    if tag.get("aria-hidden") in ("true", True):
        return True
    style = re.sub(r"\s+", "", (tag.get("style", "") or "").lower())
    return "display:none" in style or "visibility:hidden" in style


def hidden_by_ancestor(tag) -> bool:
    cur = tag
    while cur and getattr(cur, "name", None) not in (None, "[document]"):
        if element_hidden(cur):
            return True
        cur = cur.parent
    return False


def nth_of_type(tag) -> int:
    i = 0
    for sib in tag.parent.find_all(tag.name, recursive=False) if tag.parent else []:
        i += 1
        if sib is tag:
            return i
    return 1


def base36(n: int) -> str:
    """Small stable suffix for disambiguation, 1->'1', 10->'a'."""
    alphabet = string.digits + string.ascii_lowercase
    if n == 0:
        return "0"
    out = []
    while n:
        n, r = divmod(n, 36)
        out.append(alphabet[r])
    return "".join(reversed(out))


def meaningful_class(tag) -> str | None:
    """Pick one non-generic class, preferring shorter tokens."""
    classes = tag.get("class", []) or []
    for c in sorted(classes, key=len):
        token = re.sub(r"[^a-zA-Z0-9_-]", "", c).lower()
        if not token or token in _GENERIC_CLASS_WORDS:
            continue
        return c
    return None


def trim_token(s: str, max_len: int = 16) -> str:
    s = str(s)
    return s if len(s) <= max_len else s[: max_len - 3] + "..."


# --- Full path --------------------------------------------------------------

def _path_segment_full(tag) -> str:
    seg = tag.name
    if tag.has_attr("id"):
        seg += f"#{tag['id']}"
    if tag.has_attr("class"):
        classes = ".".join(sorted(tag["class"]))
        if classes:
            seg += f".{classes}"
    if tag.parent:
        sibs = tag.parent.find_all(tag.name, recursive=False)
        if len(sibs) > 1:
            seg += f":nth-of-type({nth_of_type(tag)})"
    return seg


def build_full_path(tag, unique_tags: dict[str, int]) -> str:
    segs = []
    cur = tag
    while cur and getattr(cur, "name", None) not in (None, "[document]"):
        segs.append(_path_segment_full(cur))
        cur = cur.parent

    mapped_segs = []
    for segment in reversed(segs):
        if segment not in unique_tags:
            unique_tags[segment] = len(unique_tags) + 1
        mapped_segs.append(str(unique_tags[segment]))

    return " > ".join(mapped_segs)


# --- Compact path -----------------------------------------------------------

def _path_segment_compact(tag) -> str:
    """
    Short segment:
      - Always include tag name.
      - Prefer #id, otherwise a single meaningful .class.
      - Add a small base36 index only if same-tag siblings exist.
    """
    seg = tag.name
    if tag.has_attr("id"):
        seg += f"#{trim_token(tag['id'])}"
    else:
        cls = meaningful_class(tag)
        if cls:
            seg += f".{trim_token(cls)}"

    if tag.parent:
        same = tag.parent.find_all(tag.name, recursive=False)
        if len(same) > 1:
            seg += f"~{base36(nth_of_type(tag))}"

    return seg


def build_compact_path(
    tag,
    *,
    max_depth: int = 4,
    prefer_semantics: bool = True,
    unique_tags: dict[str, int],
) -> str:
    """
    Build a concise breadcrumb path.
      - Limit depth.
      - Prefer semantic ancestors.
      - Collapse long ID/class tokens.
    """
    ancestors = []
    cur = tag
    while cur and getattr(cur, "name", None) not in (None, "[document]"):
        ancestors.append(cur)
        cur = cur.parent
    ancestors = list(reversed(ancestors))

    if prefer_semantics:
        filtered = []
        for el in ancestors:
            if el.name in ("html", "body"):
                continue
            if el.name in _SEMANTIC_TAGS or el is ancestors[-1]:
                filtered.append(el)
            elif el.has_attr("id") or meaningful_class(el):
                filtered.append(el)
        ancestors = filtered

    if len(ancestors) > max_depth:
        ancestors = ancestors[-max_depth:]

    mapped_segs = []
    for segment in [_path_segment_compact(el) for el in ancestors]:
        if segment not in unique_tags:
            unique_tags[segment] = len(unique_tags) + 1
        mapped_segs.append(str(unique_tags[segment]))

    return " / ".join(mapped_segs)


# --- Core extraction --------------------------------------------------------

def extract_text_with_paths(
    html: str,
    *,
    min_len: int = 1,
    compact: bool = True,
    max_depth: int = 4,
    unique_tags: dict[str, int],
) -> list[tuple[str, str]]:
    """
    Return visible natural-text nodes as (path, text) tuples.
    - compact=True returns concise semantic paths.
    - compact=False returns full CSS-like paths.
    """
    soup = BeautifulSoup(html, "html.parser")
    results: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()

    for comment in soup.find_all(string=lambda t: isinstance(t, Comment)):
        comment.extract()

    for node in soup.find_all(string=True):
        if not isinstance(node, NavigableString):
            continue
        parent = node.parent
        if not parent or parent.name in _SKIP_TAGS:
            continue
        if hidden_by_ancestor(parent):
            continue

        text = normalize_space(str(node))
        if len(text) < min_len or not re.search(r"\S", text):
            continue

        path = (
            build_compact_path(parent, max_depth=max_depth, unique_tags=unique_tags)
            if compact
            else build_full_path(parent, unique_tags=unique_tags)
        )
        item = (path, text)
        if item in seen:
            continue
        seen.add(item)
        results.append(item)

    return results


# --- URL wrapper ------------------------------------------------------------

def extract_from_url(
    url: str,
    *,
    timeout: int = 10,
    min_len: int = 1,
    compact: bool = True,
    max_depth: int = 4,
) -> tuple[list[tuple[str, str]], dict[str, int]]:
    """Fetch a webpage and return (path, text) tuples of visible natural text."""
    unique_tags: dict[str, int] = {}
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/122.0 Safari/537.36"
        )
    }
    resp = requests.get(url, headers=headers, timeout=timeout)
    resp.raise_for_status()
    if resp.apparent_encoding:
        resp.encoding = resp.apparent_encoding
    return (
        extract_text_with_paths(
            resp.text,
            min_len=min_len,
            compact=compact,
            max_depth=max_depth,
            unique_tags=unique_tags,
        ),
        unique_tags,
    )
