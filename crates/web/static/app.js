// shoddy-raid web interface SPA frontend.
// Talks DIRECTLY to the daemon via gRPC-Web (no web server HTTP proxy bridge).
// The generated client stubs and protobuf message classes are bundled into
// bundle.js by build.js; it exposes the `proto` global this file depends on.

'use strict';

// --- Daemon endpoint configuration -----------------------------------------
// Resolution order:
//   1. Explicit override (manual/advanced): window.SHODDY_DAEMON_ENDPOINT set
//      before app.js runs, or a ?daemon=<url> query param.
//   2. Beacon discovery: the web server listens for UDP beacons from running
//      daemons and exposes them at /api/daemon-endpoint (host = daemon's real
//      IP, port = its listen port, scheme = http/https). We use that.
//   3. Last resort: same host as this page on port 9000.
async function resolveDaemonEndpoint() {
    if (typeof window !== 'undefined' && window.SHODDY_DAEMON_ENDPOINT) {
        return String(window.SHODDY_DAEMON_ENDPOINT);
    }
    try {
        const params = new URLSearchParams(location.search);
        if (params.get('daemon')) {
            return params.get('daemon');
        }
    } catch (_) { /* non-browser context */ }

    try {
        const res = await fetch('/api/daemon-endpoint', { cache: 'no-store' });
        if (res.ok) {
            const data = await res.json();
            const found = (data.daemons || []).find((d) => d && d.endpoint);
            if (found) {
                return found.endpoint;
            }
        }
    } catch (_) { /* web server unreachable or no daemons yet */ }

    const scheme = location.protocol === 'https:' ? 'https' : 'http';
    const host = (location.hostname || '127.0.0.1');
    return scheme + '://' + host + ':9000';
}

// --- Clients -----------------------------------------------------------------
let authService = null;
let poolService = null;
let clientsReadyPromise = null;

async function createClients() {
    const endpoint = await resolveDaemonEndpoint();
    authService = new proto.shoddyraid.AuthServiceClient(endpoint, null, null);
    poolService = new proto.shoddyraid.PoolServiceClient(endpoint, null, null);
}

function ensureClients() {
    if (!clientsReadyPromise) {
        clientsReadyPromise = createClients().catch((e) => {
            // Allow a retry on the next call after a failure.
            clientsReadyPromise = null;
            throw e;
        });
    }
    return clientsReadyPromise;
}

// Kick off discovery now so clients are ready by the time the user interacts.
ensureClients();

// --- Session -----------------------------------------------------------------
// The daemon issues a session token on Authenticate; every other RPC requires
// it in the "shoddyraid-session" metadata key. We keep it in sessionStorage so
// a page refresh does not log the user out, and attach it to each call.
const SESSION_KEY = 'shoddy-raid-session';
const USER_KEY = 'shoddy-raid-user';

function getSessionToken() {
    try {
        return sessionStorage.getItem(SESSION_KEY);
    } catch (_) {
        return null;
    }
}

function setSession(token, username) {
    try {
        if (token) {
            sessionStorage.setItem(SESSION_KEY, token);
            if (username) {
                sessionStorage.setItem(USER_KEY, username);
            }
        } else {
            sessionStorage.removeItem(SESSION_KEY);
            sessionStorage.removeItem(USER_KEY);
        }
    } catch (_) { /* storage unavailable: session will not survive refresh */ }
}

function getStoredUser() {
    try {
        return sessionStorage.getItem(USER_KEY);
    } catch (_) {
        return null;
    }
}

// Metadata object for authenticated calls. Empty when no token is present —
// the daemon answers with an unauthenticated error and we bounce to login.
function authMetadata() {
    const token = getSessionToken();
    return token ? { 'shoddyraid-session': token } : {};
}

let currentUser = null; // username of the logged-in user (display + self-service calls)

// --- Small DOM helpers ---------------------------------------------------------
function $(id) {
    return document.getElementById(id);
}

function show(el) {
    el.classList.remove('hidden');
}

function hide(el) {
    el.classList.add('hidden');
}

function setStatus(el, text, isError) {
    el.textContent = text || '';
    el.classList.toggle('error', !!isError);
}

// Wraps a grpc-web unary callback call in a Promise.
function unaryCall(client, method, request) {
    return new Promise((resolve, reject) => {
        client[method](request, authMetadata(), (err, response) => {
            if (err) {
                reject(err);
            } else {
                resolve(response);
            }
        });
    });
}

// gRPC status code 16 = UNAUTHENTICATED.
function isUnauthenticatedError(err) {
    return err && Number(err.code) === 16;
}

async function handleAuthFailure() {
    setSession(null, null);
    currentUser = null;
    myEffectivePerms = null;
    showView('login');
    setStatus($('login-status'), 'Your session expired or was not recognized. Please log in again.', true);
}

// --- Views ---------------------------------------------------------------------
function showView(name) {
    hide($('login-screen'));
    hide($('browser-view'));
    hide($('admin-view'));
    hide($('admin-user-detail'));
    hide($('admin-group-detail'));
    $('topbar').classList.toggle('hidden', name === 'login');
    if (name === 'login') {
        show($('login-screen'));
    } else if (name === 'browser') {
        show($('browser-view'));
    } else if (name === 'admin') {
        show($('admin-view'));
    } else if (name === 'admin-user') {
        show($('admin-user-detail'));
    } else if (name === 'admin-group') {
        show($('admin-group-detail'));
    }
}

// --- Formatting ------------------------------------------------------------------
function formatBytes(n) {
    const num = Number(n);
    if (!isFinite(num) || num < 0) {
        return String(n);
    }
    const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
    let value = num;
    let unit = 0;
    while (value >= 1024 && unit < units.length - 1) {
        value /= 1024;
        unit += 1;
    }
    const rounded = unit === 0 ? String(value) : value.toFixed(2);
    return rounded + ' ' + units[unit];
}

function shortHash(hash, chars) {
    if (!hash) {
        return '';
    }
    const n = chars || 16;
    return hash.length <= n * 2 ? hash : hash.slice(0, n) + '\u2026' + hash.slice(-n);
}

// --- Login -----------------------------------------------------------------------
$('login-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const username = $('login-username').value;
    const password = $('login-password').value;

    const request = new proto.shoddyraid.AuthenticateRequest();
    request.setUsername(username);
    request.setPassword(password);

    try {
        const response = await unaryCall(authService, 'authenticate', request);
        setSession(response.getToken(), username);
        currentUser = username;
        $('user-btn').textContent = username;
        $('login-password').value = '';
        setStatus($('login-status'), '');
        showView('browser'); // leave the login screen
        navigateTo([]); // start at the pool root
    } catch (err) {
        setStatus($('login-status'), 'Authentication failed: ' + err.message, true);
    }
});

// --- Directory browser -------------------------------------------------------------
let currentPath = []; // array of path components; [] is the root

function joinDisplayPath(components) {
    return '/' + components.join('/');
}

async function navigateTo(pathComponents) {
    await ensureClients();
    currentPath = pathComponents.slice();
    renderBreadcrumb();
    setStatus($('browse-status'), 'Loading\u2026', false);
    $('dir-tbody').innerHTML = '';

    const request = new proto.shoddyraid.ListDirectoryRequest();
    for (const component of pathComponents) {
        if (component.length > 0) {
            request.addPathComponents(component);
        }
    }

    let response;
    try {
        response = await unaryCall(poolService, 'listDirectory', request);
    } catch (err) {
        if (isUnauthenticatedError(err)) {
            handleAuthFailure();
            return;
        }
        setStatus($('browse-status'), 'Failed to list directory: ' + err.message, true);
        return;
    }

    const tbody = $('dir-tbody');
    tbody.innerHTML = '';

    // Directories first (alphabetical), then files (alphabetical).
    const entries = response.getEntriesList().slice();
    entries.sort((a, b) => {
        if (a.getIsDir() !== b.getIsDir()) {
            return a.getIsDir() ? -1 : 1;
        }
        return a.getName().localeCompare(b.getName());
    });

    for (const entry of entries) {
        const tr = document.createElement('tr');
        tr.className = 'entry-row' + (entry.getIsDir() ? ' dir' : ' file');

        const iconTd = document.createElement('td');
        iconTd.textContent = entry.getIsDir() ? '\uD83D\uDCC1' : '\uD83D\uDCC4';

        const nameTd = document.createElement('td');
        nameTd.textContent = entry.getName();

        const sizeTd = document.createElement('td');
        sizeTd.className = 'num';
        if (entry.getIsDir()) {
            sizeTd.textContent = '\u2014';
        } else {
            sizeTd.textContent = formatBytes(entry.getFileSize());
        }

        const hashTd = document.createElement('td');
        if (!entry.getIsDir() && entry.getStoredHash()) {
            hashTd.textContent = shortHash(entry.getStoredHash());
            hashTd.title = entry.getStoredHash();
        } else {
            hashTd.textContent = '\u2014';
        }

        const aonTd = document.createElement('td');
        if (entry.getIsDir()) {
            aonTd.textContent = '\u2014';
        } else {
            aonTd.textContent = entry.getAllOrNothing() ? 'yes' : 'no';
        }

        const sbTd = document.createElement('td');
        sbTd.className = 'num';
        if (entry.getIsDir()) {
            sbTd.textContent = '\u2014';
        } else {
            const ids = entry.getSuperblockIdsList();
            sbTd.textContent = String(ids.length);
            if (ids.length > 0) {
                sbTd.title = 'superblocks: ' + ids.join(', ');
            }
        }

        tr.appendChild(iconTd);
        tr.appendChild(nameTd);
        tr.appendChild(sizeTd);
        tr.appendChild(hashTd);
        tr.appendChild(aonTd);
        tr.appendChild(sbTd);

        tr.addEventListener('click', () => {
            if (entry.getIsDir()) {
                navigateTo(currentPath.concat(entry.getName()));
            } else {
                downloadFile(currentPath.concat(entry.getName()), entry.getName());
            }
        });

        tbody.appendChild(tr);
    }

    setStatus($('browse-status'), entries.length + ' entr' + (entries.length === 1 ? 'y' : 'ies') + ' in ' + joinDisplayPath(pathComponents), false);
}

function renderBreadcrumb() {
    const nav = $('breadcrumb');
    nav.innerHTML = '';

    const makeCrumb = (label, target) => {
        const a = document.createElement('a');
        a.href = '#';
        a.textContent = label;
        a.addEventListener('click', (e) => {
            e.preventDefault();
            navigateTo(target);
        });
        return a;
    };

    nav.appendChild(makeCrumb('<root>', []));
    let prefix = [];
    for (const component of currentPath) {
        prefix = prefix.concat(component);
        const sep = document.createTextNode(' / ');
        nav.appendChild(sep);
        nav.appendChild(makeCrumb(component, prefix.slice()));
    }
}

// --- Download -----------------------------------------------------------------------
function toUint8Array(value) {
    if (value instanceof Uint8Array) {
        return value;
    }
    if (typeof value === 'string') {
        // Binary string: one char per byte.
        const out = new Uint8Array(value.length);
        for (let i = 0; i < value.length; i += 1) {
            out[i] = value.charCodeAt(i) & 0xff;
        }
        return out;
    }
    if (value && typeof value.byteLength === 'number') {
        return new Uint8Array(value.buffer || value, value.byteOffset || 0, value.byteLength);
    }
    throw new Error('Unsupported data chunk type: ' + Object.prototype.toString.call(value));
}

async function downloadFile(pathComponents, displayName) {
    await ensureClients();
    setStatus($('browse-status'), 'Downloading ' + joinDisplayPath(pathComponents) + '\u2026', false);

    const request = new proto.shoddyraid.ReadFileRequest();
    for (const component of pathComponents) {
        if (component.length > 0) {
            request.addPathComponents(component);
        }
    }

    // Server-streaming gRPC-Web call: PoolService::ReadFile. Chunks arrive as
    // data events; the final chunk carries the status fields.
    const stream = poolService.readFile(request, authMetadata());
    const chunks = [];
    let totalBytes = 0;
    let finalStatus = null;

    await new Promise((resolve) => {
        stream.on('data', (response) => {
            if (response.getFinal()) {
                finalStatus = response;
            }
            const data = response.getData();
            if (data && data.length > 0) {
                chunks.push(toUint8Array(data));
                totalBytes += data.length;
            }
        });

        stream.on('error', (err) => {
            // Stream-level failure: report it in the result dialog.
            finalStatus = null;
            if (isUnauthenticatedError(err)) {
                handleAuthFailure();
            } else {
                showDownloadResult(displayName, null, err);
            }
            resolve();
        });

        stream.on('end', () => {
            // All-or-nothing abort: the partial bytes must not be saved — discard
            // them and just report the status. The pool DB record stays; data
            // deletion is a user action.
            const aborted = !!(finalStatus && finalStatus.getAbortedAndDeleted());
            if (!aborted && totalBytes > 0) {
                const blob = new Blob(chunks, { type: 'application/octet-stream' });
                saveBlob(blob, displayName);
            }
            showDownloadResult(displayName, finalStatus, null);
            resolve();
        });
    });

    // Refresh the listing (an all-or-nothing abort may have changed state).
    navigateTo(currentPath);
}

function saveBlob(blob, filename) {
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename || 'download';
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    // Give the browser a moment to start the download before revoking.
    setTimeout(() => URL.revokeObjectURL(url), 10000);
}

function showDownloadResult(name, finalStatus, streamError) {
    $('dl-name').textContent = name;
    const table = $('dl-table');
    table.innerHTML = '';

    const row = (label, value, isError) => {
        const tr = document.createElement('tr');
        const td1 = document.createElement('td');
        td1.textContent = label;
        const td2 = document.createElement('td');
        td2.textContent = value;
        if (isError) {
            td2.classList.add('error-text');
        }
        tr.appendChild(td1);
        tr.appendChild(td2);
        table.appendChild(tr);
    };

    let message = '';
    let isError = false;

    if (streamError) {
        row('Result', 'FAILED', true);
        row('Error code', String(streamError.code));
        row('Error message', streamError.message || '');
        message = 'The download failed before it could finish.';
        isError = true;
    } else if (!finalStatus) {
        row('Result', 'COMPLETED (no status reported)', false);
        message = 'The daemon did not send a final status chunk.';
    } else {
        const hashMatch = finalStatus.getWholeFileHashMatch();
        const unrecoverable = finalStatus.getUnrecoverableSuperblocksList();
        const aborted = finalStatus.getAbortedAndDeleted();

        row('Result', hashMatch && !aborted ? 'OK' : (aborted ? 'ABORTED' : 'COMPLETED WITH ERRORS'), !hashMatch || aborted);
        row('Whole-file hash match', hashMatch ? 'yes \u2713' : 'NO \u2717', !hashMatch);

        if (unrecoverable.length > 0) {
            row('Unrecoverable superblocks (' + unrecoverable.length + ')', unrecoverable.join(', '), true);
            message = 'The listed superblocks contained damage that could not be reconstructed; their regions were zero-filled in the downloaded data.';
        } else {
            row('Unrecoverable superblocks', 'none', false);
        }

        if (aborted) {
            row('Aborted early (all-or-nothing)', 'yes', true);
            message = 'This file was added with all-or-nothing: the read aborted on the first unrecoverable region, so no data was delivered.';
        } else if (!hashMatch && unrecoverable.length === 0) {
            message = 'The recovered data does not match its stored hash. The downloaded bytes may be corrupted.';
        } else if (unrecoverable.length > 0) {
            // keep the zero-fill explanation above
        } else {
            message = 'All data was recovered and matches its stored BLAKE3 hash.';
        }
    }

    setStatus($('dl-message'), message, isError);
    show($('download-result-overlay'));
}

// --- User menu ------------------------------------------------------------------------
$('user-btn').addEventListener('click', (e) => {
    e.stopPropagation();
    $('user-menu').classList.toggle('hidden');
});

document.addEventListener('click', () => {
    hide($('user-menu'));
});

$('user-menu').addEventListener('click', (e) => {
    const li = e.target.closest('li[data-action]');
    if (!li) {
        return;
    }
    hide($('user-menu'));
    const action = li.dataset.action;
    if (action === 'change-password') {
        openChangePassword();
    } else if (action === 'admin-tools') {
        showView('admin');
        loadAdminData();
    } else if (action === 'logout') {
        logout();
    }
});

async function logout() {
    const token = getSessionToken();
    try {
        await ensureClients();
        if (token) {
            const request = new proto.shoddyraid.LogoutRequest();
            request.setToken(token);
            // Best effort: the daemon may be unreachable; clear locally anyway.
            await unaryCall(authService, 'logout', request).catch(() => {});
        }
    } catch (_) { /* ignore */ }

    setSession(null, null);
    currentUser = null;
    myEffectivePerms = null;
    setStatus($('login-status'), 'Logged out.', false);
    showView('login');
}

// --- Change password dialog ---------------------------------------------------------------
function openChangePassword() {
    $('cp-old').value = '';
    $('cp-new').value = '';
    $('cp-confirm').value = '';
    setStatus($('change-password-status'), '', false);
    show($('change-password-overlay'));
    $('cp-old').focus();
}

$('change-password-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const oldPassword = $('cp-old').value;
    const newPassword = $('cp-new').value;
    const confirm = $('cp-confirm').value;

    if (newPassword !== confirm) {
        setStatus($('change-password-status'), 'New passwords do not match.', true);
        return;
    }

    await ensureClients();
    // ChangeOwnPassword is ungated (always permissible) but self-only: the
    // daemon verifies this username matches the session owner.
    const request = new proto.shoddyraid.ChangeOwnPasswordRequest();
    request.setUsername(currentUser || '');
    request.setOldPassword(oldPassword);
    request.setNewPassword(newPassword);

    try {
        await unaryCall(authService, 'changeOwnPassword', request);
        setStatus($('change-password-status'), 'Password changed.', false);
        setTimeout(() => hide($('change-password-overlay')), 800);
    } catch (err) {
        if (isUnauthenticatedError(err)) {
            handleAuthFailure();
            return;
        }
        setStatus($('change-password-status'), 'Failed: ' + err.message, true);
    }
});

// --- Dialog close buttons ------------------------------------------------------------------
document.querySelectorAll('[data-close-dialog]').forEach((btn) => {
    btn.addEventListener('click', () => {
        const overlay = btn.closest('.dialog-overlay');
        if (overlay) {
            hide(overlay);
        }
    });
});

// Close a dialog when clicking its backdrop.
document.querySelectorAll('.dialog-overlay').forEach((overlay) => {
    overlay.addEventListener('click', (e) => {
        if (e.target === overlay) {
            hide(overlay);
        }
    });
});

// Close any open dialog(s) when Escape is pressed.
document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') {
        return;
    }
    document.querySelectorAll('.dialog-overlay:not(.hidden)').forEach((overlay) => {
        hide(overlay);
    });
});

// --- Pool details -----------------------------------------------------------------------------
$('pool-details-btn').addEventListener('click', async () => {
    await ensureClients();
    setStatus($('pool-details-status'), 'Loading\u2026', false);
    $('pool-details-table').innerHTML = '';
    $('pool-disks-tbody').innerHTML = '';
    $('space-bar-used').style.width = '0%';
    $('space-bar-legend').textContent = '';

    const request = new proto.shoddyraid.InfoRequest();
    let response;
    try {
        response = await unaryCall(poolService, 'info', request);
    } catch (err) {
        if (isUnauthenticatedError(err)) {
            handleAuthFailure();
            return;
        }
        setStatus($('pool-details-status'), 'Failed: ' + err.message, true);
        show($('pool-details-overlay'));
        return;
    }

    const table = $('pool-details-table');
    const row = (label, value) => {
        const tr = document.createElement('tr');
        const td1 = document.createElement('td');
        td1.textContent = label;
        const td2 = document.createElement('td');
        td2.textContent = value;
        tr.appendChild(td1);
        tr.appendChild(td2);
        table.appendChild(tr);
    };

    row('Total disks', String(response.getTotalDisks()));
    row('Raw pool size', formatBytes(response.getRawPoolBytes()));
    row('Usable pool size (RAID efficiency ' + response.getEfficiency().toFixed(1) + '%)', formatBytes(response.getUsablePoolBytes()));
    row('Used space (allocated superblocks \u00d7 logical size)', formatBytes(response.getUsedBytes()));
    row('Free space', formatBytes(response.getFreeBytes()));

    // Horizontal bar: used vs free of the usable pool.
    const used = Number(response.getUsedBytes());
    const free = Number(response.getFreeBytes());
    const total = used + free;
    if (total > 0) {
        const pct = Math.min(100, Math.max(0, (used / total) * 100));
        $('space-bar-used').style.width = pct.toFixed(2) + '%';
        $('space-bar').setAttribute('aria-label', 'Used space: ' + formatBytes(used) + ' of ' + formatBytes(total));
        $('space-bar-legend').textContent =
            '\u2588 Used ' + formatBytes(used) + ' (' + pct.toFixed(1) + '%)\u2003\u2591 Free ' + formatBytes(free);
    } else {
        $('space-bar-used').style.width = '0%';
        $('space-bar-legend').textContent = 'No usable space reported by the daemon.';
    }

    row('Total files', String(response.getTotalFiles()));
    row('Stored file bytes', formatBytes(response.getStoredFileBytes()));
    row('Superblocks (allocated / total)', response.getAllocatedSuperblocks() + ' / ' + response.getTotalSuperblocks());
    row('Logical superblock size', formatBytes(response.getLogicalSuperblockSize()));

    const unusable = response.getUnusableSuperblocks();
    if (unusable > 0) {
        row('Unusable superblocks (retired)', String(unusable));
    } else {
        row('Unusable superblocks', 'none detected');
    }

    const disksTbody = $('pool-disks-tbody');
    for (const disk of response.getDisksList()) {
        const tr = document.createElement('tr');
        const cells = [disk.getPath(), formatBytes(disk.getSize()), formatBytes(disk.getBlockSize()), disk.getSerial() || '\u2014'];
        for (const text of cells) {
            const td = document.createElement('td');
            td.textContent = text;
            tr.appendChild(td);
        }
        disksTbody.appendChild(tr);
    }

    setStatus($('pool-details-status'), '', false);
    show($('pool-details-overlay'));
});

// --- Admin view ---------------------------------------------------------------------------------
$('exit-admin-btn').addEventListener('click', () => {
    showView('browser'); // back to the file browser; its last listing is preserved
});

let adminUsersCache = [];   // UserEntry[] backing the user list + detail screen
let adminGroupsCache = [];  // GroupEntry[] backing the group list + detail screen
let editingUser = null;     // username currently open on the user detail screen
let editingGroup = null;    // group name currently open on the group detail screen
// Effective permission names of the logged-in session (own + groups union,
// wildcard-aware). Null when unknown — `can()` then fails closed.
let myEffectivePerms = null;
// Valid permission names (wildcard first) from ListPermissions; null when the
// daemon does not expose it and the UI falls back to free-text inputs.
let adminPermissionsCache = null;

async function loadAdminData() {
    await ensureClients();
    // Fail closed: drop any grants from a previous session until this load
    // succeeds and recomputes them for the current user.
    myEffectivePerms = null;
    const usersStatus = $('users-status');
    const groupsStatus = $('groups-status');
    setStatus(usersStatus, 'Loading\u2026', false);
    setStatus(groupsStatus, '', false);

    let usersResponse;
    let groupsResponse;
    try {
        [usersResponse, groupsResponse] = await Promise.all([
            unaryCall(authService, 'listUsers', new proto.shoddyraid.ListUsersRequest()),
            unaryCall(authService, 'listGroups', new proto.shoddyraid.ListGroupsRequest()),
        ]);
    } catch (err) {
        if (isUnauthenticatedError(err)) {
            handleAuthFailure();
            return;
        }
        setStatus(usersStatus, 'Failed to load users: ' + err.message, true);
        setStatus(groupsStatus, 'Failed to load groups: ' + err.message, true);
        return;
    }

    // Load the canonical permission list for the checkbox pickers. Failure is
    // non-fatal: the tables fall back to free-text inputs.
    adminPermissionsCache = null;
    try {
        const permsResponse = await unaryCall(
            authService, 'listPermissions', new proto.shoddyraid.ListPermissionsRequest()
        );
        adminPermissionsCache = permsResponse.getPermissionsList().slice();
    } catch (err) {
        if (isUnauthenticatedError(err)) {
            handleAuthFailure();
            return;
        }
        // Keep null: the detail screens fall back to free-text inputs.
    }

    adminUsersCache = usersResponse.getUsersList().slice();
    adminGroupsCache = groupsResponse.getGroupsList().slice();
    myEffectivePerms = computeMyEffectivePerms();
    renderAdminLists(adminUsersCache);
    // Hide the create forms when this session lacks the matching grant.
    $('create-user-form').classList.toggle('hidden', !can('AuthService/CreateUser'));
    $('create-group-form').classList.toggle('hidden', !can('AuthService/CreateGroup'));
    setStatus(usersStatus, '', false);
}

// --- Permission picker helpers -------------------------------------------------
// Splits a comma-separated permission string into a Set of names.
function parsePermSet(permString) {
    const set = new Set();
    for (const part of String(permString).split(',')) {
        const name = part.trim();
        if (name) {
            set.add(name);
        }
    }
    return set;
}

// Effective permissions of the logged-in user: union of own + group grants,
// mirroring the daemon's login-time computation. Null when unknown.
function computeMyEffectivePerms() {
    if (!currentUser) {
        return null;
    }
    const me = adminUsersCache.find(u => u.getUsername() === currentUser);
    if (!me) {
        return null;
    }
    const set = parsePermSet(me.getPermissions());
    for (const gname of me.getGroupNamesList()) {
        const group = adminGroupsCache.find(g => g.getName() === gname);
        if (group) {
            for (const name of parsePermSet(group.getPermissions())) {
                set.add(name);
            }
        }
    }
    return set;
}

// True when the current session's effective permissions include `permName`
// (or the "*" wildcard). Fails closed when unknown.
function can(permName) {
    if (!myEffectivePerms) {
        return false;
    }
    return myEffectivePerms.has('*') || myEffectivePerms.has(permName);
}

// Joins a permission Set back into the canonical string form. If the wildcard
// is present it is sent as the bare "*" — the daemon stores it verbatim and
// treats it as all-permissions when computing effective permissions.
function permSetToString(set) {
    if (set.has('*')) {
        return '*';
    }
    return Array.from(set).sort().join(',');
}

// Builds a checkbox grid of every valid permission name inside `container`,
// checking the ones present in `checkedSet`. Returns the created checkboxes.
function buildPermCheckboxes(container, checkedSet) {
    const box = document.createElement('div');
    box.className = 'perm-grid';
    const boxes = [];
    for (const name of adminPermissionsCache) {
        const label = document.createElement('label');
        label.className = 'check-label perm-check';
        const cb = document.createElement('input');
        cb.type = 'checkbox';
        cb.value = name;
        cb.checked = checkedSet.has(name);
        label.appendChild(cb);
        label.appendChild(document.createTextNode(' ' + name));
        box.appendChild(label);
        boxes.push(cb);
    }
    container.appendChild(box);
    return boxes;
}

// Renders the compact admin lists: one row per user / group with an Edit
// button that opens a dedicated detail screen (permissions, and for users
// also group membership). Keeps the list readable as entries grow.
function renderAdminLists(users) {
    const ulist = $('users-list');
    ulist.innerHTML = '';
    for (const user of users) {
        const li = document.createElement('li');
        li.className = 'list-row';

        const nameSpan = document.createElement('span');
        nameSpan.className = 'list-name';
        nameSpan.textContent = user.getUsername();

        const metaSpan = document.createElement('span');
        metaSpan.className = 'list-meta';
        const groupNames = user.getGroupNamesList();
        const groupsText = groupNames.length ? groupNames.join(', ') : '\u2014';
        let permCount;
        if (adminPermissionsCache) {
            const total = adminPermissionsCache.filter(n => n !== '*').length;
            const ownSet = parsePermSet(user.getPermissions());
            if (ownSet.has('*')) {
                permCount = 'all permissions';
            } else {
                permCount = ownSet.size + '/' + total + ' permissions';
            }
        } else {
            permCount = user.getPermissions() || 'no permissions';
        }
        metaSpan.textContent = groupsText + '\u00b7 ' + permCount;

        li.appendChild(nameSpan);
        li.appendChild(metaSpan);

        // Buttons appear only when this session holds the required grants
        // (the daemon enforces them anyway; hiding keeps the UI honest).
        if (can('AuthService/SetUserPermissions') && can('AuthService/SetGroupsForUser')) {
            const editBtn = document.createElement('button');
            editBtn.type = 'button';
            editBtn.className = 'row-btn';
            editBtn.textContent = 'Edit';
            editBtn.addEventListener('click', () => openUserDetail(user.getUsername()));
            li.appendChild(editBtn);
        }

        if (can('AuthService/ResetUserPassword')) {
            const resetBtn = document.createElement('button');
            resetBtn.type = 'button';
            resetBtn.className = 'row-btn';
            resetBtn.textContent = 'Reset password';
            resetBtn.addEventListener('click', () => {
                const newPassword = prompt('New password for \u201c' + user.getUsername() + '\u201d:');
                if (newPassword === null) {
                    return; // cancelled
                }
                if (newPassword.length === 0) {
                    setStatus($('users-status'), 'Password must not be empty.', true);
                    return;
                }
                resetUserPassword(user.getUsername(), newPassword);
            });
            li.appendChild(resetBtn);
        }

        ulist.appendChild(li);
    }

    const glist = $('groups-list');
    glist.innerHTML = '';
    for (const group of adminGroupsCache) {
        const li = document.createElement('li');
        li.className = 'list-row';

        const nameSpan = document.createElement('span');
        nameSpan.className = 'list-name';
        nameSpan.textContent = group.getName();

        const metaSpan = document.createElement('span');
        metaSpan.className = 'list-meta';
        if (adminPermissionsCache) {
            const total = adminPermissionsCache.filter(n => n !== '*').length;
            const ownSet = parsePermSet(group.getPermissions());
            if (ownSet.has('*')) {
                metaSpan.textContent = 'all permissions';
            } else {
                metaSpan.textContent = ownSet.size + '/' + total + ' permissions';
            }
        } else {
            metaSpan.textContent = group.getPermissions() || 'no permissions';
        }

        li.appendChild(nameSpan);
        li.appendChild(metaSpan);

        if (can('AuthService/SetGroupPermissions')) {
            const editBtn = document.createElement('button');
            editBtn.type = 'button';
            editBtn.className = 'row-btn';
            editBtn.textContent = 'Edit';
            editBtn.addEventListener('click', () => openGroupDetail(group.getName()));
            li.appendChild(editBtn);
        }

        glist.appendChild(li);
    }
}

// Opens the user detail screen: group membership + own permissions.
function openUserDetail(username) {
    const entry = adminUsersCache.find(u => u.getUsername() === username);
    if (!entry) {
        return;
    }
    editingUser = username;
    $('user-detail-title').textContent = 'Edit user \u201c' + username + '\u201d';

    // Group membership checkboxes (or a placeholder when no groups exist).
    const memberBox = $('user-membership-box');
    memberBox.innerHTML = '';
    if (adminGroupsCache.length === 0) {
        memberBox.textContent = '(no groups defined)';
    } else {
        const memberSet = new Set(entry.getGroupNamesList());
        for (const group of adminGroupsCache) {
            const label = document.createElement('label');
            label.className = 'check-label';
            const cb = document.createElement('input');
            cb.type = 'checkbox';
            cb.value = group.getName();
            cb.checked = memberSet.has(group.getName());
            label.appendChild(cb);
            label.appendChild(document.createTextNode(' ' + group.getName()));
            memberBox.appendChild(label);
        }
    }

    // Own permissions grid (or free-text fallback).
    const permBox = $('user-perms-box');
    permBox.innerHTML = '';
    if (adminPermissionsCache) {
        buildPermCheckboxes(permBox, parsePermSet(entry.getPermissions()));
    } else {
        const input = document.createElement('input');
        input.type = 'text';
        input.className = 'perms-input';
        input.placeholder = 'e.g. PoolService/ReadFile,AuthService/ListUsers or *';
        input.value = entry.getPermissions();
        permBox.appendChild(input);
    }

    setStatus($('user-detail-status'), '', false);
    showView('admin-user');
}

// Saves the user detail screen: group membership + own permissions (the user's
// OWN permissions only — never any derived/effective value).
async function saveUserDetail(username) {
    try {
        await ensureClients();

        const setGroupsRequest = new proto.shoddyraid.SetGroupsForUserRequest();
        setGroupsRequest.setUsername(username);
        for (const cb of $('user-membership-box').querySelectorAll('input[type=checkbox]')) {
            if (cb.checked) {
                setGroupsRequest.addGroupNames(cb.value);
            }
        }
        await unaryCall(authService, 'setGroupsForUser', setGroupsRequest);

        let savedPerms;
        const permBox = $('user-perms-box');
        if (adminPermissionsCache) {
            const checked = new Set(
                Array.from(permBox.querySelectorAll('input[type=checkbox]'))
                    .filter(cb => cb.checked)
                    .map(cb => cb.value)
            );
            savedPerms = permSetToString(checked);
        } else {
            savedPerms = (permBox.querySelector('.perms-input') || {}).value.trim() || '';
        }

        const permsRequest = new proto.shoddyraid.SetUserPermissionsRequest();
        permsRequest.setUsername(username);
        permsRequest.setPermissions(savedPerms);
        await unaryCall(authService, 'setUserPermissions', permsRequest);

        // Keep the client-side cache in sync with what was just saved.
        const entry = adminUsersCache.find(u => u.getUsername() === username);
        if (entry) {
            entry.setGroupNamesList(
                Array.from($('user-membership-box').querySelectorAll('input[type=checkbox]'))
                    .filter(cb => cb.checked)
                    .map(cb => cb.value)
            );
            entry.setPermissions(savedPerms);
        }

        renderAdminLists(adminUsersCache);
        setStatus($('users-status'), 'Saved user \u201c' + username + '\u201d.', false);
        showView('admin');
    } catch (err) {
        if (isUnauthenticatedError(err)) {
            handleAuthFailure();
            return;
        }
        setStatus($('user-detail-status'), 'Failed to save: ' + err.message, true);
    }
}

// Opens the group detail screen: permissions only.
function openGroupDetail(name) {
    const entry = adminGroupsCache.find(g => g.getName() === name);
    if (!entry) {
        return;
    }
    editingGroup = name;
    $('group-detail-title').textContent = 'Edit group \u201c' + name + '\u201d';

    const permBox = $('group-perms-box');
    permBox.innerHTML = '';
    if (adminPermissionsCache) {
        buildPermCheckboxes(permBox, parsePermSet(entry.getPermissions()));
    } else {
        const input = document.createElement('input');
        input.type = 'text';
        input.className = 'perms-input';
        input.placeholder = 'e.g. PoolService/ReadFile,AuthService/ListUsers or *';
        input.value = entry.getPermissions();
        permBox.appendChild(input);
    }

    setStatus($('group-detail-status'), '', false);
    showView('admin-group');
}

async function resetUserPassword(username, newPassword) {
    await ensureClients();
    const request = new proto.shoddyraid.ResetUserPasswordRequest();
    request.setUsername(username);
    request.setNewPassword(newPassword);
    try {
        await unaryCall(authService, 'resetUserPassword', request);
        setStatus($('users-status'), 'Password reset for \u201c' + username + '\u201d.', false);
    } catch (err) {
        if (isUnauthenticatedError(err)) {
            handleAuthFailure();
            return;
        }
        setStatus($('users-status'), 'Failed to reset password: ' + err.message, true);
    }
}

// Saves the group detail screen: permissions only.
async function saveGroupDetail(name) {
    try {
        await ensureClients();

        let savedPerms;
        const permBox = $('group-perms-box');
        if (adminPermissionsCache) {
            const checked = new Set(
                Array.from(permBox.querySelectorAll('input[type=checkbox]'))
                    .filter(cb => cb.checked)
                    .map(cb => cb.value)
            );
            savedPerms = permSetToString(checked);
        } else {
            savedPerms = (permBox.querySelector('.perms-input') || {}).value.trim() || '';
        }

        const request = new proto.shoddyraid.SetGroupPermissionsRequest();
        request.setName(name);
        request.setPermissions(savedPerms);
        await unaryCall(authService, 'setGroupPermissions', request);

        // Keep the client-side cache in sync with what was just saved.
        const entry = adminGroupsCache.find(g => g.getName() === name);
        if (entry) {
            entry.setPermissions(savedPerms);
        }

        renderAdminLists(adminUsersCache);
        setStatus($('groups-status'), 'Saved group \u201c' + name + '\u201d.', false);
        showView('admin');
    } catch (err) {
        if (isUnauthenticatedError(err)) {
            handleAuthFailure();
            return;
        }
        setStatus($('group-detail-status'), 'Failed to save: ' + err.message, true);
    }
}

$('create-user-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const username = $('create-user-username').value;
    const password = $('create-user-password').value;

    const request = new proto.shoddyraid.CreateUserRequest();
    request.setUsername(username);
    request.setPassword(password);

    try {
        await unaryCall(authService, 'createUser', request);
        setStatus($('users-status'), 'Created user \u201c' + username + '\u201d.', false);
        $('create-user-form').reset();
        loadAdminData();
    } catch (err) {
        if (isUnauthenticatedError(err)) {
            handleAuthFailure();
            return;
        }
        setStatus($('users-status'), 'Failed to create user: ' + err.message, true);
    }
});

$('create-group-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const name = $('create-group-name').value;

    const request = new proto.shoddyraid.CreateGroupRequest();
    request.setName(name);

    try {
        await unaryCall(authService, 'createGroup', request);
        setStatus($('groups-status'), 'Created group \u201c' + name + '\u201d.', false);
        $('create-group-form').reset();
        loadAdminData();
    } catch (err) {
        if (isUnauthenticatedError(err)) {
            handleAuthFailure();
            return;
        }
        setStatus($('groups-status'), 'Failed to create group: ' + err.message, true);
    }
});

// Detail-screen action buttons: Save persists, Cancel/Back return to the list.
$('user-detail-save-btn').addEventListener('click', () => {
    if (editingUser) {
        saveUserDetail(editingUser);
    }
});
$('user-detail-cancel-btn').addEventListener('click', () => showView('admin'));
$('user-detail-back-btn').addEventListener('click', () => showView('admin'));

$('group-detail-save-btn').addEventListener('click', () => {
    if (editingGroup) {
        saveGroupDetail(editingGroup);
    }
});
$('group-detail-cancel-btn').addEventListener('click', () => showView('admin'));
$('group-detail-back-btn').addEventListener('click', () => showView('admin'));

// --- Startup --------------------------------------------------------------------------------------
// If a session token survived in sessionStorage, try to resume the session by
// listing the root directory. On success we go straight into the browser view;
// on failure (expired/unknown token) we land on the login screen.
(async function init() {
    if (!getSessionToken()) {
        showView('login');
        return;
    }
    try {
        await ensureClients();
        const request = new proto.shoddyraid.ListDirectoryRequest();
        await unaryCall(poolService, 'listDirectory', request);
        // Token accepted: resume the session.
        currentUser = getStoredUser() || null;
        if (currentUser) {
            $('user-btn').textContent = currentUser;
        }
        showView('browser');
        navigateTo([]);
    } catch (_) {
        setSession(null, null);
        showView('login');
    }
})();
