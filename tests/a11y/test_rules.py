"""Markup rules of docs/ACCESSIBILITY.md that no copied tier holds (#306)."""

import re
from pathlib import Path

import pytest
from bs4 import BeautifulSoup

from wslcb_licensing_tracker.display import OUTCOME_STYLES

ROOT = Path(__file__).resolve().parents[2]
ENDORSEMENTS = "/admin/endorsements?section="


def _templates():
    return sorted((ROOT / "templates").rglob("*.html"))


def test_every_scroll_wrapper_holds_its_hidden_text():
    """`sr-only` text is absolute: without `relative`, it widens the page instead (#335)."""
    wrappers = [
        (path.name, tag)
        for path in _templates()
        for tag in re.findall(
            r"<div[^>]*\boverflow-x-auto\b[^>]*>", path.read_text(encoding="utf-8")
        )
    ]
    assert wrappers, "no wrapper found: an empty scan is not a pass"
    assert not [w for w in wrappers if not re.search(r"[\"\s]relative[\"\s]", w[1])]


def test_no_control_hides_its_focus():
    """`focus:outline-none` needs a ring of its own, or a row that shows one."""
    bare = [
        f"{path.relative_to(ROOT)}:{n}"
        for path in _templates()
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        if "focus:outline-none" in line and "focus:ring" not in line
        if 'tabindex="-1"' not in line  # <main>: the skip link's target, not a control
        if "event.stopPropagation()" not in line  # a row's link: the <tr> shows the ring
    ]
    assert not bare


def test_every_animation_stops_for_reduced_motion():
    lines = [ln for p in _templates() for ln in p.read_text(encoding="utf-8").splitlines()]
    animated = [ln.strip() for ln in lines if re.search(r"(?<![-:\w])animate-(?!none)", ln)]
    assert animated, "no animation found: an empty scan is not a pass"
    assert not [ln for ln in animated if "motion-reduce:animate-none" not in ln]


def _uncommented(path):
    """The file without its Jinja and block comments, on the same line numbers."""
    return re.sub(
        r"{#.*?#}|/\*.*?\*/",
        lambda m: "\n" * m.group().count("\n"),
        path.read_text(encoding="utf-8"),
        flags=re.DOTALL,
    )


def test_no_message_relies_on_an_alert():
    """Orca with Firefox never speaks one: a `role="status"` line does it (#356)."""
    scripts = [p for p in (ROOT / "static/js").glob("*.js") if not p.name.endswith(".min.js")]
    pages = _templates()
    assert scripts, "no script found: an empty scan is not a pass"
    assert pages, "no template found: an empty scan is not a pass"
    alert = re.compile(r"""\brole\b[^>\n]*\balert\b|aria-live|ariaLive|alertdialog""")
    bad = [
        f"{path.relative_to(ROOT)}:{n}"
        for path in [*pages, *scripts]
        for n, line in enumerate(_uncommented(path).splitlines(), 1)
        if alert.search(line)
    ]
    assert not bad


@pytest.mark.parametrize("url", ["/", "/search", "/entities", "/admin/users", "/no-such-page"])
def test_every_page_loads_with_an_empty_line_for_a_failed_request(a11y_request, url):
    """One inserted with its text in it is as silent as an alert (#356)."""
    page = BeautifulSoup(a11y_request(url)[1], "lxml")
    (line,) = page.select("#request-status")
    assert (line["role"], line.get_text()) == ("status", "")
    assert not line.find_parent("template")


@pytest.mark.parametrize(
    ("url", "text"),
    [
        (f"{ENDORSEMENTS}endorsements&flash=aliased", "Alias saved."),
        (f"{ENDORSEMENTS}substances&flash=substance_name_required", "Substance name is required."),
        ("/admin/users?error=Seeded+error", "Seeded error"),
    ],
    ids=["done", "error", "users"],
)
def test_every_banner_is_a_status_line(a11y_request, url, text):
    page = BeautifulSoup(a11y_request(url)[1], "lxml")
    (line,) = page.select(".js-flash-banner [role]")
    assert (line["role"], _text(line)) == ("status", text)


def test_a_skip_link_comes_first_and_reaches_main(a11y_request):
    _, html = a11y_request("/")
    body = html[html.index("<body") :]
    first = re.search(r"<a [^>]*>", body).group()
    assert 'href="#main"' in first
    assert re.search(r'<main id="main"[^>]* tabindex="-1"', body)


@pytest.mark.parametrize(
    "url",
    [
        "/admin/",
        "/admin/endorsements",
        "/admin/entities/review",
        "/admin/audit-log",
        "/admin/users",
    ],
)
def test_the_admin_nav_marks_the_current_page(a11y_request, url):
    _, html = a11y_request(url)
    nav = html[html.index('aria-label="Admin navigation"') :]
    nav = nav[: nav.index("</nav>")]
    assert re.findall(r'<a href="([^"]+)"[^>]*aria-current="page"', nav) == [url]


def test_red_text_stays_readable_on_a_red_tint_and_on_hover():
    """axe never hovers, and skips a single character such as the banner's cross.

    red-600 is 4.41:1 on red-50, and red-500 is 3.76:1 on white. The tint may be
    on an element above the text, so a file is read up to the tint's closing tag.
    """
    tint = re.compile(r"<(a|div)\b[^>]*\bbg-red-50\b[^>]*>.*?</\1>", re.DOTALL)
    bad = []
    for path in _templates():
        html = path.read_text(encoding="utf-8")
        bad += [path.name for block in tint.finditer(html) if "text-red-600" in block.group()]
        bad += [path.name for _ in re.finditer(r"text-red-500\b", html)]
    assert not bad


def test_gray_500_is_not_on_a_ground_that_darkens_on_hover():
    """gray-500 is 4.31:1 on co-purple-50 and 4.39:1 on gray-100; axe never hovers."""
    ground = re.compile(
        r"<(a|button|tr|li)\b[^>]*\bhover:bg-(?:co-purple-50|gray-100)(?![/\d])[^>]*>.*?</\1>",
        re.DOTALL,
    )
    blocks = [
        (path.name, block.group())
        for path in _templates()
        for block in ground.finditer(path.read_text(encoding="utf-8"))
    ]
    assert blocks, "no such ground found: an empty scan is not a pass"
    # An icon needs 3:1, not 4.5:1.
    assert not [b for b in blocks if "text-gray-500" in b[1] and "<svg" not in b[1]]


def test_a_page_that_is_not_there_is_not_offered(a11y_request):
    """A dead Prev or Next can't be told from a live one by its colour."""
    for page, dead, live in ((1, "Prev", "Next"), (2, "Next", "Prev")):
        _, html = a11y_request(f"/admin/audit-log?page={page}")
        links = " ".join(re.findall(r"<a [^>]*>([^<]*)</a>", html))
        assert live in links
        assert dead not in html


def test_the_skip_link_passes_the_admin_nav_too(a11y_request):
    _, html = a11y_request("/admin/users")
    assert html.count('id="main"') == 1
    assert html.index('aria-label="Admin navigation"') < html.index('id="main"')


# --- a control repeated down a list names its row (#339) -----------------------

REVIEW = "/admin/entities/review?tab="
CONTROLS = "button, summary, select, textarea, input:not([type=hidden])"
# Page, its rows, what names a row, and what each control in the rows shows.
ROW_ACTIONS = {
    "aliases": (
        f"{ENDORSEMENTS}endorsements",
        "#endo-tbody tr",
        "td:nth-of-type(2) > span:first-child",
        {"Rename", "Save", "Remove alias", "Confirm", "Cancel"},
    ),
    "suggestions": (
        f"{ENDORSEMENTS}suggestions",
        "tbody tr",
        "td > span.font-medium",
        {"Accept…", "Create alias", "Dismiss"},
    ),
    "codes": (
        f"{ENDORSEMENTS}codes",
        ".code-row",
        "span.font-semibold",
        {"+ Add endorsement", "Add & reprocess", "✕"},
    ),
    "users": ("/admin/users", "tbody tr:has(button)", "td:first-of-type", {"Remove"}),
    "audit log": (
        "/admin/audit-log",
        "tbody tr:has(summary)",
        "td:first-of-type, td:nth-of-type(3), td:nth-of-type(4)",
        {"View details"},
    ),
    "review queue": (
        f"{REVIEW}main",
        "li:has(> details)",
        "a.font-medium",
        {"Accept AI", "Accept rules", "Set other…", "Set", "Not a name"},
    ),
    "links": (f"{REVIEW}links", "li:has(form)", "a.font-medium", {"Link", "Dismiss"}),
    "couples": (
        f"{REVIEW}couples",
        "li:has(form)",
        "a.font-medium",
        {"Save split", "Keep whole"},
    ),
    "links of an entity": (
        "/entity/{variant}?stay=1",
        "[data-testid=links-panel] tbody tr:has(button)",
        "td:first-of-type a, td:nth-of-type(2)",
        {"Unlink"},
    ),
    "dismissals of an entity": (
        "/entity/{person}",
        "[data-testid=links-panel] tbody tr:has(button)",
        "td:first-of-type a, td:nth-of-type(2)",
        {"Undo"},
    ),
}


def _text(node):
    return " ".join(node.get_text().split())


def _shown_and_name(row, control):
    """What a control shows, and the name a screen reader hears for it."""
    if control.name in ("button", "summary"):
        shown = _text(control)
    else:
        label = control.get("id") and row.find("label", attrs={"for": control["id"]})
        shown = _text(label or control.find_parent("label") or BeautifulSoup("", "lxml"))
    return shown, control.get("aria-label") or shown


@pytest.mark.parametrize("where", ROW_ACTIONS)
def test_a_repeated_control_names_its_row(a11y_request, a11y_env, where):
    url, rows, named_by, actions = ROW_ACTIONS[where]
    status, html = a11y_request(url.format_map(a11y_env[1]))
    assert status == 200
    seen, bad = set(), []
    for row in BeautifulSoup(html, "lxml").select(rows):
        names = [_text(n) for n in row.select(named_by)]
        assert names, f"nothing names this row: {_text(row)[:80]}"
        assert all(names), f"nothing names this row: {_text(row)[:80]}"
        for control in row.select(CONTROLS):
            shown, name = _shown_and_name(row, control)
            if control.get("type") == "radio":  # its label is the choice: the group names the row
                group = control.find_parent(attrs={"role": "radiogroup"})
                name = f"{group['aria-label'] if group else ''} {name}"
            if control.name in ("button", "summary"):
                seen.add(shown)
            # "Code 450" names its row as "code 450" inside a sentence.
            missing = [n for n in names if n.lower() not in name.lower()]
            # 2.5.3: a voice user says what is shown. A lone symbol can't be said.
            if missing or (len(shown) > 1 and shown not in name):
                bad.append((shown, name))
    assert actions <= seen, "a list the seed left empty is not a pass"
    assert not bad


# --- two forms with the same fields (#343) ----------------------------------------


@pytest.mark.parametrize("url", ["/entity/{variant}?stay=1", "/entity/{person}"])
def test_forms_with_the_same_fields_are_named_by_their_headings(a11y_request, a11y_env, url):
    """Someone moving by field hears the form's name, never the heading above it."""
    status, html = a11y_request(url.format_map(a11y_env[1]))
    assert status == 200
    panel = BeautifulSoup(html, "lxml").select_one("[data-testid=links-panel]")
    headings = {h["id"]: _text(h) for h in panel.select("h3[id]")}
    forms = panel.select("form:has(select, textarea, input:not([type=hidden]))")
    names = [headings.get(form.get("aria-labelledby")) for form in forms]
    assert names == ["Same as…", "Not linked to…"]


# --- the current page, and symbols (#339) ----------------------------------------


@pytest.mark.parametrize(
    ("url", "current"),
    [
        ("/search?page=1", "1"),
        ("/search?page=50", "50"),
        ("/admin/audit-log?page=2", "2"),
        (f"{ENDORSEMENTS}substances", "Regulated Substances"),
        (f"{ENDORSEMENTS}endorsements", "Endorsement List"),
        (f"{ENDORSEMENTS}suggestions", "Duplicate Suggestions"),
        (f"{ENDORSEMENTS}codes", "Code Mappings"),
    ],
)
def test_pagers_and_tabs_mark_the_current_one(a11y_request, url, current):
    """Its colour or its underline alone says nothing to a screen reader (1.4.1)."""
    page = BeautifulSoup(a11y_request(url)[1], "lxml")
    marked = [_text(n) for n in page.select("[aria-current=page]") if "/admin/" not in _href(n)]
    assert [re.sub(r" \d+$", "", text) for text in marked] == [current]


@pytest.mark.parametrize(
    ("query", "chosen"),
    [
        ("", ["All", "Most Active"]),
        ("type=person&sort=name", ["People", "A\u2013Z"]),
        ("type=organization&subtype=business", ["Organizations", "Most Active", "Business"]),
    ],
)
def test_the_entity_filters_mark_the_chosen_one(a11y_request, query, chosen):
    page = BeautifulSoup(a11y_request(f"/entities?{query}")[1], "lxml")
    assert [_text(n) for n in page.select("a[aria-current=true]")] == chosen


def _href(node):
    return node.get("href", "")


SYMBOL = re.compile("[\u2600-\u27bf\u2b00-\u2bff\u23e9-\u23fa\U0001f300-\U0001faff]")


def test_every_emoji_is_hidden_or_stands_in_a_named_control():
    """An <option> holds text only, so its emoji can't be hidden (docs/STYLE.md)."""
    hidden = re.compile(
        r"<!--.*?-->|{#.*?#}|<option\b.*?</option>|<(script|style)\b.*?</\1>"
        r'|<span\b[^>]*\baria-hidden="true"[^>]*>.*?</span>'
        r"|<button\b[^>]*\baria-label=[^>]*>[^<]*</button>",
        re.DOTALL,
    )
    pages = {path: path.read_text(encoding="utf-8") for path in _templates()}
    assert any(SYMBOL.search(html) for html in pages.values()), "no emoji: not a pass"
    assert not [
        (path.name, line.strip())
        for path, html in pages.items()
        for line in hidden.sub("", html).splitlines()
        if SYMBOL.search(line)
    ]


def _said(a11y_request, url: str) -> BeautifulSoup:
    """The page at *url* without what a screen reader skips."""
    page = BeautifulSoup(a11y_request(url)[1], "lxml")
    for node in page.select("[aria-hidden=true]"):
        node.decompose()
    return page


def test_the_dashboard_says_each_scrape_status_as_a_word(a11y_request):
    table = _said(a11y_request, "/admin/").select_one("table")
    said = {_text(row.select("td")[1]) for row in table.select("tbody tr")}
    assert said == {"success", "error", "unchanged", "running"}


def _outcome_rows(a11y_request, status: str) -> list[tuple[str, str]]:
    """Each result for *status*: its badge's words, and its record page's URL."""
    page = _said(a11y_request, f"/search?section_type=new_application&outcome_status={status}")
    table = page.select_one("#results table")
    rows = table.select("tbody tr") if table else []
    column = [_text(th) for th in table.select("th")].index("Outcome") if rows else None
    return [
        (_text(row.select("td")[column]), row.select_one("a[href^='/record/']")["href"])
        for row in rows
    ]


def test_each_outcome_badge_says_a_word(a11y_request):
    """Its symbols are hidden: without a word, the cell reads as empty (#348)."""
    said = {
        status: {badge for badge, _ in _outcome_rows(a11y_request, status)}
        for status in OUTCOME_STYLES
    }
    assert said == {  # an empty set is a state the seed doesn't make
        "approved": {"Approved"},
        "discontinued": {"Discontinued"},
        "pending": {"Pending"},
        "data_gap": {"Data Unavailable"},
        "unknown": {"Unknown"},
    }


def test_each_outcome_has_one_name_everywhere(a11y_request):
    """The filter's name is the badge's, the record page's and the home page's (#349)."""
    options = _said(a11y_request, "/search").select("#outcome_status option[value]")
    # An option can't hide its symbol, so the name is what follows it.
    names = {o["value"]: _text(o).split(" ", 1)[1] for o in options if o["value"]}
    assert set(names) == set(OUTCOME_STYLES)

    home = _said(a11y_request, "/")
    for status, name in names.items():
        rows = _outcome_rows(a11y_request, status)
        assert rows, f"the seed makes no {status} application"
        badge, record = rows[0]
        banner = _said(a11y_request, record).select_one("[data-testid=outcome-label]")
        tile = home.select_one(f"a[href$='outcome_status={status}'] div")
        assert banner, f"{record} names no outcome for {status}"
        assert tile, f"the home page has no {status} tile"
        assert (badge, _text(banner), _text(tile)) == (name, name, name), status
