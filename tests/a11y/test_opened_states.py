"""What the axe sweep never sees, in the same browser (#330).

The sweep loads each page and touches nothing. Here the dialog, the dropdown
and the banners are used by keyboard and scanned while open, every page is
laid out 320 px wide, the fade at a table's right edge is compared, and the
error pages and the signed-out view are scanned.
Runs where the sweep runs: with ``A11Y_TIERS=browser``, in ``browser.yml``.
Asked for and unable to run, it fails; ``test_tier_switch.py`` holds that (#357).
A person still has to check them with a screen reader: docs/ACCESSIBILITY.md.
"""

import os

import pytest

from . import axe_check
from .test_a11y_axe import HERE

pytestmark = pytest.mark.skipif(
    "browser" not in [t.strip() for t in os.environ.get("A11Y_TIERS", "").split(",")],
    reason="set A11Y_TIERS=browser to run the browser tier",
)
SUBSTANCES = "/admin/endorsements?section=substances"
SUBSTANCE = "Test substance"  # seed.py's
ALIASES = "/admin/endorsements?section=endorsements"
# The host's proxy always sends it, and with it the dev admin email is ignored.
SIGNED_OUT = {"X-Forwarded-Proto": "https"}
FOCUSED = "() => document.activeElement.id || document.activeElement.tagName"


@pytest.fixture(scope="package", autouse=True)
def tier(request):
    """Playwright, with the live server up: a skip on the way there is a failure.

    Autouse and as wide as the server's own fixtures, so it comes before them. A
    test that reached them first would take their skip as its own, and pass.
    """
    try:
        from playwright import sync_api

        request.getfixturevalue("a11y_base_url")
    except (pytest.skip.Exception, ImportError) as e:
        pytest.fail(f"the browser tier was asked for, and can't run: {e}", pytrace=False)
    return sync_api


@pytest.fixture(scope="module")
def browser(tier):
    with tier.sync_playwright() as p:
        chromium = p.chromium.launch()
        yield chromium
        chromium.close()


@pytest.fixture
def page(browser, a11y_base_url):
    """A page whose ``goto`` takes a path."""
    context = browser.new_context(base_url=a11y_base_url, bypass_csp=True)
    context.set_default_timeout(5000)
    yield context.new_page()
    context.close()


@pytest.fixture
def scan(a11y_axe_tags):
    """axe's violations on a page as it stands."""
    _, source = axe_check.load_axe(HERE / "vendor")
    return lambda page: axe_check.axe_violations(page, source, a11y_axe_tags)


# --- the delete dialog --------------------------------------------------------


@pytest.fixture
def dialog(page):
    """The delete dialog, opened from its button by keyboard."""
    page.goto(SUBSTANCES)
    page.get_by_role("button", name=f"Delete {SUBSTANCE}").press("Enter")
    return page.get_by_role("dialog", name="Delete Regulated Substance")


def test_the_dialog_opens_named_and_focused(page, dialog, scan):
    assert dialog.is_visible()
    assert page.evaluate(FOCUSED) == "modal-confirm-input"
    assert dialog.evaluate("d => d.matches(':modal')"), "the page behind must be inert"
    box, view = dialog.bounding_box(), page.viewport_size
    assert box["y"] == pytest.approx((view["height"] - box["height"]) / 2, abs=2), "not centred"
    assert not scan(page)


def test_tab_never_reaches_the_page_behind_the_dialog(page, dialog):
    dialog.get_by_role("textbox").fill(SUBSTANCE)  # enables Delete: three stops
    seen = set()
    for _ in range(8):
        page.keyboard.press("Tab")
        # Past the last stop, focus is the browser's own and the page reports BODY.
        seen.add(
            page.evaluate(
                "() => { const e = document.activeElement;"
                " return e === document.body ? 'browser' :"
                " e.closest('dialog') ? 'dialog' : e.outerHTML }"
            )
        )
    assert "dialog" in seen
    assert seen <= {"dialog", "browser"}


@pytest.mark.parametrize("how", ["Escape", "Cancel"])
def test_closing_the_dialog_returns_focus_to_its_button(page, dialog, how):
    if how == "Escape":
        page.keyboard.press("Escape")
    else:
        dialog.get_by_role("button", name="Cancel").press("Enter")
    assert not dialog.is_visible()
    focused = page.evaluate("() => document.activeElement.getAttribute('aria-label')")
    assert focused == f"Delete {SUBSTANCE}"


def test_delete_waits_for_the_name(dialog):
    delete = dialog.get_by_role("button", name="Delete")
    assert delete.is_disabled()
    dialog.get_by_role("textbox").fill(SUBSTANCE)
    assert delete.is_enabled()


# --- the License Type filter ----------------------------------------------------


def test_the_license_type_filter_open(page, scan):
    page.goto("/search")
    toggle = page.locator("#endorsement-toggle")
    toggle.press("Enter")
    group = page.get_by_role("group", name="License Type")
    assert group.is_visible()
    assert not scan(page)
    page.locator("#endorsement-clear").focus()
    page.keyboard.press("Tab")  # the first stop past the panel
    assert not group.is_visible()
    assert page.evaluate(FOCUSED) == "state"


# --- results --------------------------------------------------------------------


def test_paging_keeps_the_keyboard_at_the_results(page):
    """The link pressed is swapped out, which drops focus to the top of the page."""
    page.goto("/search?q=filler")
    status = page.locator("#results-status")
    assert status.text_content() == ""
    page.get_by_role("link", name="Next").press("Enter")
    page.wait_for_function("() => document.getElementById('results-status').textContent")
    assert status.text_content() == "60 records found — page 2 of 2"
    assert page.evaluate(FOCUSED) == "results"


def test_tab_pressed_right_after_paging_goes_on_from_the_results(page):
    """Focus waits a moment for Orca (#372): a quick Tab must not start at the page's top."""
    page.goto("/search?q=filler")
    page.evaluate(
        "() => document.body.addEventListener('htmx:afterSettle', () => { window.settled = true; })"
    )
    page.get_by_role("link", name="Next").press("Enter")
    page.wait_for_function("() => window.settled")
    page.keyboard.press("Tab")
    # The first stop in the results: the server signs in as an admin, who has this link (#377).
    assert page.evaluate("() => document.activeElement.textContent.trim()") == "⤓ Export CSV"


def test_a_failed_source_view_says_so_and_can_be_retried(page, a11y_env, scan):
    page.goto("/record/{linked}".format_map(a11y_env[1]))
    badge = page.locator("[data-source-id]").first
    page.route("**/source/**", lambda route: route.fulfill(status=500))
    badge.press("Enter")
    box = page.locator(".js-request-error")
    box.wait_for()
    assert "Try again" in box.text_content()
    said = page.locator("#request-status")
    assert said.text_content() == box.text_content().strip()
    assert badge.get_attribute("aria-pressed") == "false"
    assert not scan(page)
    page.unroute("**/source/**")
    badge.press("Enter")
    page.locator("#source-viewer-content").wait_for()
    assert box.count() == 0
    assert said.text_content() == ""


# --- banners --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "text"),
    [
        (f"{ALIASES}&flash=aliased", "Alias saved."),
        (f"{SUBSTANCES}&flash=substance_name_required", "Substance name is required."),
        ("/admin/users?error=Seeded+error", "Seeded error"),
    ],
    ids=["done", "error", "users"],
)
def test_a_banner_is_put_in_after_load_and_stays(page, url, text):
    """A live region is read out when it changes, not for what it loaded with."""
    page.clock.install()
    page.goto(url)
    line = page.locator(".js-flash-banner [role=status]")
    assert line.text_content() == ""
    page.clock.run_for(60_000)
    assert line.text_content() == text
    assert line.is_visible()
    page.get_by_role("button", name="Dismiss message").press("Enter")
    assert page.locator(".js-flash-banner").count() == 0
    assert page.evaluate(FOCUSED) == "main"


# --- layout and unswept pages -----------------------------------------------------


def test_no_page_scrolls_sideways_at_320_px(page, a11y_urls):
    page.set_viewport_size({"width": 320, "height": 640})
    wide = {}
    for url in a11y_urls:
        page.goto(url)
        over = page.evaluate(
            "() => document.documentElement.scrollWidth - document.documentElement.clientWidth"
        )
        if over > 0:
            wide[url] = over
    assert not wide


@pytest.mark.parametrize("width", [320, 1280])
@pytest.mark.parametrize("action", ["Rename", "Remove alias"], ids=["rename", "unalias"])
def test_an_open_endorsement_form_is_whole(page, width, action):
    """The table scrolls in a wrapper, which cuts off a form laid over it."""
    page.set_viewport_size({"width": width, "height": 640})
    page.goto(ALIASES)
    page.locator("#endo-tbody summary", has_text=action).last.press("Enter")
    form = page.locator("#endo-tbody details[open] form")
    form.get_by_role("button").first.scroll_into_view_if_needed()
    cut = form.evaluate(
        "f => { const w = f.closest('.overflow-x-auto');"
        " return [w.scrollHeight - w.clientHeight,"
        " document.documentElement.scrollWidth - document.documentElement.clientWidth] }"
    )
    assert cut == [0, 0]


@pytest.mark.parametrize(
    ("url", "status", "headers"),
    [
        ("/no-such-page", 404, {}),
        ("/record/abc", 404, {}),
        ("/admin/", 403, {**SIGNED_OUT, "X-ExeDev-Email": "reader@example.org"}),
    ],
    ids=["no-page", "bad-id", "not-an-admin"],
)
def test_the_error_pages_have_no_axe_violations(page, scan, url, status, headers):
    page.set_extra_http_headers(headers)
    assert page.goto(url).status == status
    assert not scan(page)


def test_the_signed_out_pages_have_no_axe_violations(page, scan, a11y_urls):
    page.set_extra_http_headers(SIGNED_OUT)
    found, swept = {}, 0
    for url in (u for u in a11y_urls if not u.startswith("/admin")):
        page.goto(url)
        assert page.locator('a[href^="/admin"]').count() == 0, f"{url} is signed in"
        violations = scan(page)
        if violations:
            found[url] = violations
        swept += 1
    assert not found
    assert swept > 10  # an empty sweep is not a pass


def _right_edge(page, box):
    """A picture of a strip of the box's right edge, painted black.

    Black, as a mask also changes, by a hair, how text and round corners are smoothed.
    """
    box.evaluate("b => { b.style.background = '#000'; b.children[0].style.visibility = 'hidden' }")
    box.evaluate("b => b.scrollIntoView()")
    edge = box.bounding_box()
    strip = {"x": edge["x"] + edge["width"] - 40, "y": edge["y"] + 20, "width": 40, "height": 10}
    return page.screenshot(clip=strip, animations="allow")


@pytest.mark.parametrize("url", ["/search", "/entities", "/record/{linked}"])
@pytest.mark.parametrize("scrolled", ["fits", "to the start", "to the end"])
def test_a_table_fades_only_while_there_is_more_to_the_right(page, a11y_env, url, scrolled):
    """The fade hints at scrolling, and dims the text under it (#353)."""
    page.set_viewport_size({"width": 1280 if scrolled == "fits" else 320, "height": 800})
    page.goto(url.format_map(a11y_env[1]))
    box = page.locator(".scroll-shadow-right").first
    more = box.evaluate(
        "(b, end) => { if (end) b.scrollLeft = b.scrollWidth;"
        " return b.scrollWidth - b.clientWidth - b.scrollLeft }",
        scrolled == "to the end",
    )
    assert (more > 1) == (scrolled == "to the start"), "the page isn't in the state it tests"
    drawn = _right_edge(page, box)
    box.evaluate("b => { b.style.maskImage = b.style.webkitMaskImage = 'none' }")
    faded = drawn != _right_edge(page, box)
    assert faded == (scrolled == "to the start")


def test_the_fade_stays_whole_until_the_end_is_near(page):
    """Three quarters along, there is as much of a hint as at the start (#353)."""
    page.set_viewport_size({"width": 320, "height": 800})
    page.goto("/search")
    box = page.locator(".scroll-shadow-right").first
    start = _right_edge(page, box)
    box.evaluate("b => { b.scrollLeft = (b.scrollWidth - b.clientWidth) * 0.75 }")
    assert _right_edge(page, box) == start
