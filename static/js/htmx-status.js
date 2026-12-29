/**
 * htmx-status.js — Say what an htmx request did (#330).
 *
 * - A swap target with `data-status="<id>"` announces one sentence, the text of
 *   its `[data-status-text]`, in that status line, which sits outside the target.
 * - Any request that fails shows base.html's #request-error above its target, and
 *   says the same sentence in #request-status, which every page loads with (#356).
 * - A swap that removes the link pressed moves focus to the target.
 */
(function () {
    function statusLine(target) {
        return target.dataset.status && document.getElementById(target.dataset.status);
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
        if (line) line.textContent = '';
    });

    document.body.addEventListener('htmx:afterSettle', function (e) {
        const target = e.detail.target;
        if (e.target !== target) return; // htmx also fires it for each out-of-band swap
        const line = statusLine(target);
        const said = target.querySelector('[data-status-text]');
        if (line && said) line.textContent = said.textContent.trim().replace(/\s+/g, ' ');
        const pressed = e.detail.requestConfig.elt;
        if (!pressed.isConnected && document.activeElement === document.body && target.tabIndex === -1) {
            target.focus({ preventScroll: true });
        }
    });

    document.body.addEventListener('htmx:responseError', showError);
    document.body.addEventListener('htmx:sendError', showError);
}());
