# ensuring-accessibility guard asset a11y_html.py v2
"""Accessible-name and reference checks over HTML, with the standard library.

Copied unedited by the ensuring-accessibility skill's `guard` mode; the
skill's `audit` mode also runs its own copy over any repo's templates. Two
entry points:

- `check_template(source)` reads raw Jinja, Blade or HTML template source;
- `check_document(html)` reads a rendered page or an HTMX fragment.

Rules (each finding names one):

- `control-name`: an `input` (not hidden), `select` or `textarea` needs a name
  from `aria-label`, `aria-labelledby`, a `<label for>` with text, or a
  wrapping `<label>` (which names only its first labelable control, and none
  when it has its own `for`). A `placeholder` and a `title` are not names.
  Submit and reset inputs have a default name; a button input needs `value`,
  an image input `alt`.
- `icon-only-name`: a `button` or `a href` needs text, an `img` with `alt`, or
  `aria-label` / `aria-labelledby`. Text under `aria-hidden="true"` doesn't
  count; template output (`{{ }}`, `@lang(...)`, Alpine's `x-text`) does.
- `img-alt`: an `img` needs an `alt` attribute; `alt=""` marks it decorative.
- `th-scope` (templates only): a `th` needs `scope` set to `col`, `row`,
  `colgroup` or `rowgroup`. This is the cohort's baseline and stricter than
  WCAG, which lets a table whose headers are its first row or column go without
  (H63). So a rendered page isn't held to it: a Markdown library writes such
  tables, and no template edit would add the attribute.
- `title-attr` (templates only): `title=` carries no information. Exempt:
  `iframe` and `frame` (it is their name), `abbr` (WCAG H28), and `link` and
  `style`, where it is metadata nobody sees.
- `dangling-ref` (full documents only): every `for`, `aria-labelledby` and
  `aria-describedby` id exists on the page. A fragment may point at its
  parent page, so only a document with a doctype, `<html>` or `<body>` is
  checked.

A bound attribute (`:aria-label`, `x-bind:alt`, `v-bind:aria-labelledby`)
counts as the attribute. In template source, a tag built by template syntax
outside a quoted value (`<input {{ attrs }}>`, `<input @if($x) disabled
@endif>`) and a control with a templated or bound `id` can't be judged, so
they are **skipped** and counted, never guessed. Alpine's `@click=` is an
attribute, not a Blade directive. Template comments are blanked first, and
`<` and `>` inside `{% %}` and `{{ }}` are ignored, keeping line numbers.

End tags HTML lets you leave out (`li`, `option`, `td`, `tr`, `p`, `dt`,
`dd`) are closed as a browser closes them, and the tree is walked without
recursion, so a long list or table can't exhaust the stack.

Run `python3 a11y_html.py --help` for the command line.
"""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass, field
from html.parser import HTMLParser
from pathlib import Path

VOID = {
    "area",
    "base",
    "br",
    "col",
    "embed",
    "hr",
    "img",
    "input",
    "link",
    "meta",
    "source",
    "track",
    "wbr",
}
FOREIGN = {"svg", "math"}
LABELABLE = {"input", "select", "textarea", "button", "meter", "output", "progress"}
RAW_TEXT = {"script", "style"}
TITLE_OK = {"iframe", "frame", "abbr", "link", "style"}
DEFAULT_NAMED_INPUTS = {"submit", "reset"}
SCOPES = {"col", "row", "colgroup", "rowgroup"}
CELL = {"td", "th"}
SECTION = {"thead", "tbody", "tfoot"}
# A start tag closes these open elements, as a browser's implied end tags do.
CLOSES = {
    "li": {"li"},
    "option": {"option"},
    "optgroup": {"option", "optgroup"},
    "dt": {"dt", "dd"},
    "dd": {"dt", "dd"},
    "tr": {"tr"} | CELL,
    "td": CELL,
    "th": CELL,
    "thead": {"tr"} | CELL | SECTION,
    "tbody": {"tr"} | CELL | SECTION,
    "tfoot": {"tr"} | CELL | SECTION,
}
# A search for an element to close stops at these: a list item never closes
# across its own list, nor a cell across a table.
BOUNDARY = {
    "ul",
    "ol",
    "menu",
    "dl",
    "table",
    "thead",
    "tbody",
    "tfoot",
    "tr",
    "select",
    "datalist",
    "button",
    "template",
    "html",
    "body",
}
CLOSES_P = {
    "address",
    "article",
    "aside",
    "blockquote",
    "details",
    "div",
    "dl",
    "fieldset",
    "figure",
    "footer",
    "form",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "header",
    "hr",
    "main",
    "menu",
    "nav",
    "ol",
    "p",
    "pre",
    "section",
    "table",
    "ul",
}
BOUND = ("", ":", "x-bind:", "v-bind:")
TEXT_ATTRS = ("x-text", "x-html", "v-text", "v-html")
TEMPLATE_TEXT = re.compile(r"\{\{|\{%|\{!!|(^|[\s>])@[A-Za-z]")
# A Blade directive in a tag; `@click=` (Alpine) is an attribute, not one.
TEMPLATE_IN_TAG = re.compile(r"\{\{|\{%|\{!!|\s@[A-Za-z][\w.:-]*(?![\w.:-]|\s*=)")
QUOTED = re.compile(r"\"[^\"]*\"|'[^']*'")
COMMENTS = re.compile(r"\{#.*?#\}|\{\{--.*?--\}\}", re.DOTALL)
EXPRESSIONS = re.compile(r"\{%.*?%\}|\{\{.*?\}\}|\{!!.*?!!\}", re.DOTALL)
REF_ATTRS = ("aria-labelledby", "aria-describedby")


@dataclass
class Finding:
    rule: str
    line: int
    message: str


@dataclass
class Skipped:
    line: int
    reason: str


@dataclass
class Node:
    tag: str
    attrs: dict
    line: int
    children: list = field(default_factory=list)
    templated: bool = False
    full: bool = False

    def attr(self, name: str) -> str | None:
        return self.attrs.get(name)

    def bound(self, name: str) -> str | None:
        """The attribute, or its bound form (`:name`, `x-bind:name`)."""
        for prefix in BOUND:
            if prefix + name in self.attrs:
                return self.attrs[prefix + name]
        return None

    def bound_only(self, name: str) -> bool:
        return name not in self.attrs and self.bound(name) is not None

    def hidden(self) -> bool:
        return (self.attr("aria-hidden") or "").strip().lower() == "true"


class _Tree(HTMLParser):
    def __init__(self, template: bool):
        super().__init__(convert_charrefs=True)
        self.template = template
        self.root = Node("#root", {}, 0)
        self.stack = [self.root]
        self.raw = 0

    def _close_implied(self, tag: str) -> None:
        """Close the nearest open element `tag` ends, and all open inside it."""
        targets = set(CLOSES.get(tag, ()))
        if tag in CLOSES_P:
            targets.add("p")
        while targets:
            for i in range(len(self.stack) - 1, 0, -1):
                if self.stack[i].tag in targets:
                    del self.stack[i:]
                    break
                if self.stack[i].tag in BOUNDARY:
                    return
            else:
                return

    def handle_decl(self, decl):
        if decl.lower().startswith("doctype"):
            self.root.full = True

    def handle_starttag(self, tag, attrs):
        self._close_implied(tag)
        text = self.get_starttag_text() or ""
        templated = self.template and bool(TEMPLATE_IN_TAG.search(QUOTED.sub("", text)))
        values = {k: ("" if v is None else v) for k, v in attrs}
        node = Node(tag, values, self.getpos()[0], templated=templated)
        self.stack[-1].children.append(node)
        if tag in ("html", "body"):
            self.root.full = True
        if tag in RAW_TEXT:
            self.raw += 1
        if tag not in VOID:
            self.stack.append(node)

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        # `/>` closes an element only in SVG or MathML; HTML ignores the slash.
        foreign = any(n.tag in FOREIGN for n in self.stack[:-1])
        closes = foreign or tag in FOREIGN
        if closes and tag not in VOID and self.stack[-1].tag == tag:
            self.stack.pop()
            if tag in RAW_TEXT and self.raw:
                self.raw -= 1

    def handle_endtag(self, tag):
        for i in range(len(self.stack) - 1, 0, -1):
            if self.stack[i].tag == tag:
                del self.stack[i:]
                break
        if tag in RAW_TEXT and self.raw:
            self.raw -= 1

    def handle_data(self, data):
        if not self.raw and data:
            self.stack[-1].children.append(data)


def _blank(match) -> str:
    return re.sub(r"[^\n]", " ", match.group(0))


def _defuse(match) -> str:
    return match.group(0).replace("<", " ").replace(">", " ")


def _parse(source: str, template: bool) -> Node:
    if template:
        source = EXPRESSIONS.sub(_defuse, COMMENTS.sub(_blank, source))
    tree = _Tree(template)
    tree.feed(source)
    tree.close()
    return tree.root


def _walk(node: Node):
    """Every element below `node`, in document order, without recursion."""
    stack = [c for c in reversed(node.children) if isinstance(c, Node)]
    while stack:
        n = stack.pop()
        yield n
        stack += [c for c in reversed(n.children) if isinstance(c, Node)]


def _text(node: Node) -> str:
    """Visible text: data, `img` alt, template output; not under aria-hidden."""
    parts, stack = [], list(reversed(node.children))
    while stack:
        child = stack.pop()
        if isinstance(child, str):
            parts.append(child)
        elif child.hidden() or child.tag in RAW_TEXT:
            continue
        elif child.tag == "img":
            parts.append(child.bound("alt") or "")
        elif any(child.attr(a) for a in TEXT_ATTRS):
            parts.append("{{ bound text }}")
        else:
            stack += list(reversed(child.children))
    return " ".join(p for p in parts if p.strip())


def _is_hidden_input(node: Node) -> bool:
    return node.tag == "input" and (node.attr("type") or "").lower() == "hidden"


def _is_control(node: Node) -> bool:
    if node.tag in ("select", "textarea"):
        return True
    return node.tag == "input" and not _is_hidden_input(node)


def _labelled_by_wrap(root: Node) -> set:
    """The controls a wrapping `<label>` with no `for` names: its first one."""
    named = set()
    for label in _walk(root):
        if label.tag != "label" or label.attr("for") is not None:
            continue
        if not _text(label).strip():
            continue
        for d in _walk(label):
            if d.tag in LABELABLE and not _is_hidden_input(d):
                named.add(id(d))
                break
    return named


def _label_for_ids(root: Node) -> set:
    return {
        n.attr("for")
        for n in _walk(root)
        if n.tag == "label" and n.attr("for") and _text(n).strip()
    }


def _has_aria_name(node: Node) -> bool:
    label = (node.bound("aria-label") or "").strip()
    return bool(label) or bool((node.bound("aria-labelledby") or "").strip())


def _has_text_attr(node: Node) -> bool:
    return any(node.attr(a) for a in TEXT_ATTRS)


def _needs_text(node: Node) -> bool:
    if node.tag == "a":
        return node.bound("href") is not None
    return node.tag == "button"


def _has_text(node: Node) -> bool:
    if _has_aria_name(node) or _has_text_attr(node):
        return True
    return bool(_text(node).strip())


def _control_named(node: Node, for_ids: set, wrapped: set) -> bool:
    if _has_aria_name(node) or id(node) in wrapped:
        return True
    if node.attr("id") and node.attr("id") in for_ids:
        return True
    if node.tag == "input":
        kind = (node.attr("type") or "text").lower()
        if kind in DEFAULT_NAMED_INPUTS:
            return True
        if kind == "button":
            return bool((node.bound("value") or "").strip())
        if kind == "image":
            return bool((node.bound("alt") or "").strip())
    return False


def _unjudgeable_id(node: Node, template: bool) -> bool:
    ident = node.attr("id") or ""
    return bool(template and TEMPLATE_TEXT.search(ident)) or node.bound_only("id")


def _check_scope(node: Node) -> Finding | Skipped | None:
    scope = node.bound("scope")
    if scope is None and node.templated:
        return Skipped(node.line, "<th> is built by template syntax")
    if scope is not None:
        written = TEMPLATE_TEXT.search(scope)
        if node.bound_only("scope") or written or scope.strip().lower() in SCOPES:
            return None
    fix = 'scope="col" on a column\'s header, scope="row" on a row\'s'
    what = "has no scope" if scope is None else f"has scope={scope!r}"
    return Finding("th-scope", node.line, f"<th> {what}: {fix}")


def _check(root: Node, template: bool) -> tuple[list, list]:
    found, skipped = [], []
    for_ids = _label_for_ids(root)
    wrapped = _labelled_by_wrap(root)
    for n in _walk(root):
        tag = f"<{n.tag}>"
        if template and n.tag == "th":
            result = _check_scope(n)
            if result is not None:
                (skipped if isinstance(result, Skipped) else found).append(result)
        if n.templated:
            if _is_control(n) or n.tag in ("button", "a", "img"):
                skipped.append(Skipped(n.line, f"{tag} is built by template syntax"))
            continue
        if _is_control(n):
            if _control_named(n, for_ids, wrapped):
                pass
            elif _unjudgeable_id(n, template):
                skipped.append(Skipped(n.line, f"{tag} has a templated or bound id"))
            else:
                why = "; a placeholder is not a label" if n.attr("placeholder") else ""
                msg = f"{tag} has no accessible name{why}"
                found.append(Finding("control-name", n.line, msg))
        elif _needs_text(n) and not _has_text(n):
            msg = f"{tag} has no text or aria-label"
            found.append(Finding("icon-only-name", n.line, msg))
        if n.tag == "img" and n.bound("alt") is None:
            msg = '<img> has no alt (alt="" if decorative)'
            found.append(Finding("img-alt", n.line, msg))
        if template and "title" in n.attrs and n.tag not in TITLE_OK:
            msg = f"<{n.tag} title=> carries information"
            found.append(Finding("title-attr", n.line, msg))
    return found, skipped


def check_template(source: str) -> tuple[list, list]:
    """Findings and skipped tags in raw template source."""
    return _check(_parse(source, template=True), template=True)


def is_full_document(html: str) -> bool:
    return _parse(html, template=False).full


def check_document(html: str) -> list:
    """Findings in a rendered page; reference checks on full documents only."""
    root = _parse(html, template=False)
    found, _ = _check(root, template=False)
    if root.full:
        ids = {n.attr("id") for n in _walk(root) if n.attr("id")}
        for n in _walk(root):
            refs = []
            if n.tag == "label" and n.attr("for"):
                refs.append(("for", n.attr("for")))
            for attr in REF_ATTRS:
                refs += [(attr, ref) for ref in (n.attr(attr) or "").split()]
            for attr, ref in refs:
                if ref not in ids:
                    msg = f"'{ref}' in <{n.tag} {attr}> matches no id on the page"
                    found.append(Finding("dangling-ref", n.line, msg))
    return sorted(found, key=lambda f: f.line)


def count_controls(html: str) -> int:
    root = _parse(html, template=False)
    return sum(1 for n in _walk(root) if _is_control(n) or n.tag == "button")


USAGE = """\
Usage: python3 a11y_html.py (--template | --document) FILE... | --help

Checks each FILE and prints one tab-separated line per result:

  finding  <file>  <line>  <rule>  <message>
  skipped  <file>  <line>  <reason>        (--template only)

--template reads raw Jinja, Blade or HTML source; --document reads rendered
HTML. Exit 0: no finding. Exit 1: at least one finding. Exit 2: a bad
argument, or a file that couldn't be read; the other files are still checked
and printed, and each unreadable one is named on stderr.
"""


def main(argv: list) -> int:
    if not argv or argv[0] in ("-h", "--help"):
        print(USAGE, end="")
        return 0 if argv else 2
    mode, files = argv[0], argv[1:]
    if mode not in ("--template", "--document") or not files:
        print(USAGE, end="", file=sys.stderr)
        return 2
    any_found, unreadable = False, False
    for path in files:
        try:
            source = Path(path).read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as e:
            print(f"ERROR: cannot read {path}: {e}", file=sys.stderr)
            unreadable = True
            continue
        if mode == "--template":
            found, skipped = check_template(source)
        else:
            found, skipped = check_document(source), []
        any_found = any_found or bool(found)
        for f in found:
            print(f"finding\t{path}\t{f.line}\t{f.rule}\t{f.message}")
        for s in skipped:
            print(f"skipped\t{path}\t{s.line}\t{s.reason}")
    return 2 if unreadable else (1 if any_found else 0)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
