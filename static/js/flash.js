/**
 * flash.js — Admin flash banners: read out on load, there until dismissed (#330).
 *
 * A screen reader announces a live region when it changes, not for what the page
 * loaded with, so each banner's text is taken out and put back.
 */
(function () {
    const ANNOUNCE_AFTER_MS = 200;

    document.querySelectorAll('.js-flash-banner').forEach(function (banner) {
        const line = banner.querySelector('[role]');
        const text = line.textContent;
        line.textContent = '';
        setTimeout(function () { line.textContent = text; }, ANNOUNCE_AFTER_MS);

        banner.querySelector('button').addEventListener('click', function () {
            banner.remove();
            // The pressed button is gone; without this, focus drops to the top of the page.
            document.getElementById('main').focus();
        });
    });
}());
