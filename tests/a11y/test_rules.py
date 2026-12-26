"""Markup rules of docs/ACCESSIBILITY.md that no copied tier holds (#306)."""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _templates():
    return sorted((ROOT / "templates").rglob("*.html"))


def test_every_header_cell_has_a_scope():
    """The copied tiers don't check it: axe has no rule for a missing scope."""
    cells = [
        (path.relative_to(ROOT), cell)
        for path in _templates()
        for cell in re.findall(r"<th(?=[\s>])[^>]*>", path.read_text(encoding="utf-8"))
    ]
    assert cells, "no <th> found: an empty scan is not a pass"
    assert not [(str(path), cell) for path, cell in cells if "scope=" not in cell]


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
