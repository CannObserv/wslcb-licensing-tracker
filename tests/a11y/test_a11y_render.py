# ensuring-accessibility guard asset test_a11y_render.py v1
"""Rendered-page a11y checks over the repo's own URLs: the `render` tier.

Copied unedited by the ensuring-accessibility skill's `guard` mode, beside
`a11y_html.py`. It runs `check_document` on each page the repo's client
returns. It reads three fixtures from the drafted `conftest.py`:

- `a11y_urls`: the paths to request;
- `a11y_request`: a callable taking a path and returning `(status, html)`,
  without following redirects, with whatever auth or headers the repo needs
  (an HTMX-only route sends `HX-Request`);
- `a11y_min_controls`: the floor. Fewer controls across every page than this
  means the sweep rendered less than it should, and fails as vacuous.

Every URL must answer 200: a redirect usually means a login page was checked
instead of the page named.
"""

import importlib.util
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def _checker():
    name = "_a11y_html_for_render"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, HERE / "a11y_html.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


def test_rendered_pages_meet_the_rules(a11y_urls, a11y_request, a11y_min_controls):
    checker = _checker()
    assert a11y_urls, "a11y_urls is empty: an empty sweep is not a pass"
    problems, controls = [], 0
    for url in a11y_urls:
        status, html = a11y_request(url)
        if status != 200:
            problems.append(f"{url}: status {status}, not 200")
            continue
        for f in checker.check_document(html):
            problems.append(f"{url}:{f.line} {f.rule} {f.message}")
        controls += checker.count_controls(html)
    assert not problems, "\n".join(problems)
    pages = len(a11y_urls)
    floor = f"{controls} controls across {pages} pages, below {a11y_min_controls}"
    assert controls >= a11y_min_controls, f"{floor}: a vacuous sweep under the floor"
