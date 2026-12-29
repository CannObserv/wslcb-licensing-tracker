/**
 * htmx-status.js — Say what an htmx request did (#330).
 *
 * - A swap target with `data-status="<id>"` announces one sentence, the text of
 *   its `[data-status-text]`, in that status line, which sits outside the target.
 * - Any request that fails shows base.html's #request-error above its target, and
 *   says the same sentence in #request-status, which every page loads with (#356).
 * - A swap that removes the link pressed moves focus to the target, a moment
 *   later, and says its sentence a moment after that. Orca with Firefox often
 *   never names the target when focus moves with the swap or just after it: it is
 *   still busy with the link that went (#372).
 */
(function () {
    const MOMENT = 300; // ms, the one length tried: docs/ACCESSIBILITY.md, "Heard with Orca"
    let waiting; // the timer of what is still to be done after a swap
    let focusDueAt = null; // the target focus has yet to move to

    function statusLine(target) {
        return target.dataset.status && document.getElementById(target.dataset.status);
    }

    function focusLost() {
        return document.activeElement === document.body;
    }

    function moveFocus() {
        if (focusDueAt && focusLost()) focusDueAt.focus({ preventScroll: true });
        focusDueAt = null;
    }

    function clearError(target) {
        const above = target.previousElementSibling;
        if (above && above.matches('.js-request-error')) above.remove();
    }

    function showError(e) {
        const target = e.detail.target;
        clearError(target);
        const box = document.getElementById('request-error').content.cloneNode(true);
        document.getElementById('request-status').textContent = box.textContent.trim();
        target.before(box);
    }

    document.body.addEventListener('htmx:beforeRequest', function (e) {
        clearError(e.detail.target);
        // Both emptied, so that the same sentence twice running is still a change.
        document.getElementById('request-status').textContent = '';
        const line = statusLine(e.detail.target);
        if (line) {
            clearTimeout(waiting); // an old count is never said after a new request
            focusDueAt = null;
            line.textContent = '';
        }
    });

    document.body.addEventListener('htmx:afterSettle', function (e) {
        const target = e.detail.target;
        if (e.target !== target) return; // htmx also fires it for each out-of-band swap
        const line = statusLine(target);
        const said = target.querySelector('[data-status-text]');
        const say = () => {
            if (line && said) line.textContent = said.textContent.trim().replace(/\s+/g, ' ');
        };
        const pressed = e.detail.requestConfig.elt;
        if (pressed.isConnected || !focusLost() || target.tabIndex !== -1) {
            say();
            return;
        }
        focusDueAt = target;
        waiting = setTimeout(() => {
            moveFocus();
            waiting = setTimeout(say, MOMENT);
        }, MOMENT);
    });

    // A key pressed during the wait ends it: Tab then goes on from the target, not
    // from the top of the page.
    document.addEventListener('keydown', moveFocus, true);

    document.body.addEventListener('htmx:responseError', showError);
    document.body.addEventListener('htmx:sendError', showError);
}());
