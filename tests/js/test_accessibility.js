/**
 * test_accessibility.js — What the scripts tell a keyboard or screen-reader user (#330).
 *
 * The License Type disclosure, the one-sentence result status and a failed htmx
 * request, on the fixtures of test_htmx.js. The admin pages, and what jsdom
 * can't do (a modal dialog, layout, a real Tab), are in
 * tests/a11y/test_opened_states.py.
 */

const { describe, it, before, after, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const H = require('./htmx_harness');

const ENTITIES_START = '/entities?type=organization&subtype=tribe&sort=name';

function press(page, el, key) {
  el.dispatchEvent(new page.win.KeyboardEvent('keydown', { key, bubbles: true }));
}

describe('pages with htmx', () => {
  let server;
  let page;

  before(async () => {
    server = await H.startServer();
  });
  after(() => server.close());
  afterEach(() => {
    server.control.failWith = null;
    page.close();
  });

  describe('License Type filter', () => {
    let toggle;
    let panel;
    let search;

    beforeEach(async () => {
      page = await H.openPage(server, '/search');
      toggle = page.doc.getElementById('endorsement-toggle');
      panel = page.doc.getElementById('endorsement-panel');
      search = page.doc.getElementById('endorsement-search');
      toggle.focus();
      toggle.click();
    });

    const isOpen = () => !panel.classList.contains('hidden');

    it('is a disclosure button over a named group, not a listbox', () => {
      assert.equal(toggle.getAttribute('aria-controls'), panel.id);
      assert.equal(toggle.hasAttribute('aria-haspopup'), false);
      assert.equal(panel.getAttribute('role'), 'group');
      const caption = page.doc.getElementById(panel.getAttribute('aria-labelledby'));
      assert.equal(caption.textContent, 'License Type');
      assert.equal(page.doc.querySelector('[role="listbox"]'), null);
    });

    it('moves focus in when it opens', () => {
      assert.ok(isOpen());
      assert.equal(toggle.getAttribute('aria-expanded'), 'true');
      assert.equal(page.doc.activeElement, search);
    });

    it('closes on Escape and gives focus back to the button', () => {
      press(page, panel.querySelector('input[type="checkbox"]'), 'Escape');
      assert.equal(isOpen(), false);
      assert.equal(toggle.getAttribute('aria-expanded'), 'false');
      assert.equal(page.doc.activeElement, toggle);
    });

    it('leaves focus alone on Escape while it is closed', () => {
      toggle.click();
      const q = page.doc.querySelector('input[name="q"]');
      q.focus();
      press(page, q, 'Escape');
      assert.equal(page.doc.activeElement, q);
    });

    it('closes when focus moves past it, not while focus moves inside it', () => {
      panel.querySelector('input[type="checkbox"]').focus();
      assert.ok(isOpen());
      page.doc.getElementById('state').focus();
      assert.equal(isOpen(), false);
      assert.equal(toggle.getAttribute('aria-expanded'), 'false');
      assert.equal(page.doc.activeElement.id, 'state');
    });
  });

  describe('result updates', () => {
    let status;
    let input;
    const type = (text) => H.swapped(page, 'entities-results', () => H.type(page, input, text));
    const boxes = () => [...page.doc.querySelectorAll('.js-request-error')];
    const FAILED = /^That request failed.*Try again\.$/;

    beforeEach(async () => {
      page = await H.openPage(server, ENTITIES_START);
      status = page.doc.getElementById('entities-status');
      input = page.doc.querySelector('input[name="q"]');
    });

    it('announces one sentence, from outside the region that is swapped', async () => {
      const region = page.doc.getElementById('entities-results');
      assert.equal(page.doc.querySelector('[aria-live]'), null);
      assert.equal(status.getAttribute('role'), 'status');
      assert.equal(region.contains(status), false);
      assert.equal(status.textContent, '', 'nothing to say as the page loads');
      await type('lo');
      assert.equal(status.textContent, '3 entities');
      await type('lodge');
      assert.equal(status.textContent, '1 entity');
      assert.equal(page.doc.activeElement, input);
    });

    it('empties the line first, so the same count is announced again', async () => {
      await type('lo');
      const said = [];
      new page.win.MutationObserver(() => said.push(status.textContent))
        .observe(status, { childList: true });
      page.doc.body.addEventListener('htmx:beforeRequest', () => said.push('request'));
      await type('lodge');
      await H.until(() => said.length >= 3, 'the status to change');
      assert.deepEqual(said, ['request', '', '1 entity']);
    });

    it('says a request failed, keeps the old results, and clears it on the next try', async () => {
      const before = page.doc.getElementById('entities-results').innerHTML;
      server.control.failWith = 500;
      await assert.rejects(type('lo'));
      const [box, ...more] = boxes();
      assert.equal(more.length, 0);
      assert.match(box.textContent.trim(), FAILED);
      assert.equal(box.nextElementSibling.id, 'entities-results');
      assert.equal(status.textContent, '');
      assert.equal(page.doc.getElementById('entities-results').innerHTML, before);

      server.control.failWith = null;
      await type('lodge');
      assert.deepEqual(boxes(), []);
      assert.equal(status.textContent, '1 entity');
    });

    // Orca with Firefox never speaks a role="alert", nor a status line that
    // arrives already holding its text (#356).
    it('says the failure in a status line the page loaded with, each time', async () => {
      const line = page.doc.getElementById('request-status');
      assert.equal(line.getAttribute('role'), 'status');
      assert.equal(line.textContent, '', 'nothing to say as the page loads');
      const said = [];
      new page.win.MutationObserver(() => said.push(line.textContent))
        .observe(line, { childList: true });

      server.control.failWith = 500;
      await assert.rejects(type('lo'));
      assert.equal(line.textContent, boxes()[0].textContent.trim());
      assert.match(line.textContent, FAILED);
      await assert.rejects(type('lodge'));
      await H.until(() => said.length >= 3, 'the failure to be said again');
      assert.deepEqual(said.map((text) => FAILED.test(text) || text), [true, '', true]);

      server.control.failWith = null;
      await type('lo');
      assert.equal(line.textContent, '');
      assert.equal(line.isConnected, true);
    });

    it('shows the failure in a box that is no live region itself', async () => {
      server.control.failWith = 500;
      await assert.rejects(type('lo'));
      assert.equal(boxes()[0].closest('[role="alert"], [role="status"], [aria-live]'), null);
      assert.equal(boxes()[0].querySelector('[role], [aria-live]'), null);
    });

    it('says so when the server cannot be reached', async () => {
      server.control.failWith = 'drop';
      await assert.rejects(type('lo'), /sendError/);
      assert.equal(boxes().length, 1);
      assert.match(page.doc.getElementById('request-status').textContent, FAILED);
    });

    it('/search announces its count too', async () => {
      page.close();
      page = await H.openPage(server, '/search');
      const line = page.doc.getElementById('results-status');
      assert.equal(line.getAttribute('role'), 'status');
      await H.swapped(page, 'results', () => page.doc.getElementById('search-form').requestSubmit());
      assert.equal(line.textContent, '1 record found — page 1 of 1');
    });
  });

  // Orca with Firefox needs a moment after the link it was on is swapped out,
  // and another between focus moving and the count (#372).
  describe('paging', () => {
    const PAGE_1 = '60 records found — page 1 of 2';
    const PAGE_2 = '60 records found — page 2 of 2';
    let line;
    let said;
    const link = (text) => [...page.doc.querySelectorAll('#results a[hx-get]')]
      .find((a) => a.textContent.includes(text));
    const follow = (text) => H.swapped(page, 'results', () => {
      link(text).focus();
      link(text).click();
    });
    const focused = () => page.doc.activeElement.id;

    beforeEach(async () => {
      page = await H.openPage(server, '/search?q=paging');
      line = page.doc.getElementById('results-status');
      said = [];
      new page.win.MutationObserver(() => {
        if (line.textContent) said.push([line.textContent, focused()]);
      }).observe(line, { childList: true });
    });

    it('waits, moves focus to the results, waits, and says the count', async () => {
      await follow('Next');
      const settled = Date.now();
      assert.equal(focused(), '', 'focus moved with the swap');
      await H.until(() => focused() === 'results', 'focus to move');
      const moved = Date.now();
      assert.ok(moved - settled >= 250, `focus moved after ${moved - settled} ms`);
      assert.equal(line.textContent, '');
      await H.until(() => said.length, 'the count');
      assert.ok(Date.now() - moved >= 250, `said ${Date.now() - moved} ms after focus moved`);
      assert.deepEqual(said, [[PAGE_2, 'results']]);
    });

    it('ends the wait at a key press, so Tab goes on from the results', async () => {
      await follow('Next');
      press(page, page.doc.body, 'Tab');
      assert.equal(focused(), 'results');
      await H.until(() => said.length, 'the count');
      assert.deepEqual(said, [[PAGE_2, 'results']]);
      page.doc.getElementById('state').focus();
      page.doc.activeElement.blur();
      press(page, page.doc.body, 'Tab');
      assert.equal(focused(), '', 'a later key press moves nothing');
    });

    it('leaves focus with someone who has already moved on', async () => {
      await follow('Next');
      page.doc.getElementById('state').focus();
      await H.until(() => said.length, 'the count');
      assert.deepEqual(said, [[PAGE_2, 'state']]);
    });

    it('never says a count that a newer request has replaced', async () => {
      await follow('Next');
      await follow('Prev');
      await H.until(() => said.length, 'the count');
      assert.deepEqual(said, [[PAGE_1, 'results']]);
    });

    it('never says a count after the next request has failed', async () => {
      await follow('Next');
      server.control.failWith = 500;
      await assert.rejects(follow('Prev'));
      await new Promise((resolve) => setTimeout(resolve, 800));
      assert.deepEqual(said, []);
      assert.match(page.doc.getElementById('request-status').textContent, /^That request failed/);
    });
  });
});
