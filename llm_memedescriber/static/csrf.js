// Adds the session-bound CSRF token to every same-origin state-changing fetch().
(function () {
    const nativeFetch = window.fetch.bind(window);
    const SAFE_METHODS = new Set(['GET', 'HEAD', 'OPTIONS']);
    let tokenPromise = null;

    function loadToken() {
        if (!tokenPromise) {
            tokenPromise = nativeFetch('/api/csrf-token', { credentials: 'same-origin' })
                .then(response => (response.ok ? response.json() : null))
                .then(data => (data && data.csrf_token) || null)
                .catch(() => null)
                .then(token => {
                    if (!token) tokenPromise = null;  // not signed in yet: try again on the next call
                    return token;
                });
        }
        return tokenPromise;
    }

    window.fetch = async function (input, init) {
        init = init || {};
        const request = input instanceof Request ? input : null;
        const method = (init.method || (request && request.method) || 'GET').toUpperCase();
        const url = new URL(request ? request.url : String(input), window.location.href);
        if (SAFE_METHODS.has(method) || url.origin !== window.location.origin) {
            return nativeFetch(input, init);
        }
        const send = async () => {
            const token = await loadToken();
            if (!token) return nativeFetch(input, init);
            const headers = new Headers(init.headers || (request ? request.headers : undefined));
            if (!headers.has('X-CSRF-Token')) headers.set('X-CSRF-Token', token);
            return nativeFetch(input, Object.assign({}, init, { headers }));
        };
        const response = await send();
        // The session may have been replaced (e.g. another tab signed in again): fetch a fresh token and retry once.
        // A Request input has a one-shot body, so it is not retried.
        if (response.status === 403 && !request && await isCsrfRejection(response)) {
            tokenPromise = null;
            return send();
        }
        return response;
    };

    async function isCsrfRejection(response) {
        try {
            const body = await response.clone().json();
            return typeof body.detail === 'string' && body.detail.includes('CSRF');
        } catch (e) {
            return false;
        }
    }
})();
