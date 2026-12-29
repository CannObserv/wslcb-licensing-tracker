"""The seeded app, served for as long as Orca listens to it (#361).

pytest runs this file only when it is named, so the suite never collects it::

    HOLD_TO=held.json uv run pytest --no-cov tests/orca/serve.py

It writes the server's address and the seed's ids to ``HOLD_TO``, then waits for
that file to be deleted. The server and its scratch database are the browser
tier's own (``tests/a11y/conftest.py``), and pytest cleans both up.
"""

import json
import os
import time
from pathlib import Path

from tests.a11y.conftest import a11y_base_url, a11y_env  # noqa: F401 - fixtures

LONGEST_S = 1200


def test_serve(a11y_env, a11y_base_url):  # noqa: F811 - the fixtures above
    held = Path(os.environ["HOLD_TO"])
    writing = held.with_suffix(".part")
    writing.write_text(json.dumps({"url": a11y_base_url, "ids": a11y_env[1]}), encoding="utf-8")
    writing.rename(held)  # whole, or not there
    end = time.monotonic() + LONGEST_S
    while held.exists() and time.monotonic() < end:
        time.sleep(0.5)
