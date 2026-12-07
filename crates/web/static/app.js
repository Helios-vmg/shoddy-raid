// shoddy-raid web interface SPA frontend.
// Talks DIRECTLY to the daemon via gRPC-Web (no web server HTTP proxy bridge).
// The generated client stubs (auth_grpc_web_pb.js, pool_grpc_web_pb.js) and
// the protobuf message classes (auth_pb.js, pool_pb.js) use CommonJS require()
// import style; they must be bundled/resolved at build time (Browserify/Webpack)
// into a static JS file the browser consumes. Here we load them as plain scripts
// (the bundler resolves the require() imports at compile time).

// --- Daemon endpoint configuration ---
// The browser connects to the daemon directly via gRPC-Web. The endpoint is
// resolved in this order:
//   1. Explicit override (manual/advanced): window.SHODDY_DAEMON_ENDPOINT set
//      before app.js runs, or a ?daemon=<url> query param.
//   2. Beacon discovery: the web server listens for UDP beacons from running
//      daemons and exposes them at /api/daemon-endpoint (host = daemon's real
//      IP, port = its listen port, scheme = http/https). We use that.
//   3. Last resort: same host as this page on port 9000 (only if no beacon was
//      seen and no override was given).
async function resolveDaemonEndpoint() {
    // 1) Explicit overrides.
    if (typeof window !== 'undefined' && window.SHODDY_DAEMON_ENDPOINT) {
        return String(window.SHODDY_DAEMON_ENDPOINT);
    }
    try {
        const params = new URLSearchParams(location.search);
        if (params.get('daemon')) {
            return params.get('daemon');
        }
    } catch (_) { /* non-browser context */ }

    // 2) Ask the web server for beacon-discovered daemons.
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

    // 3) Last resort: same host as the page, port 9000.
    const scheme = location.protocol === 'https:' ? 'https' : 'http';
    const host = (location.hostname || '127.0.0.1');
    return scheme + '://' + host + ':9000';
}

// --- Clients ---
// The gRPC-Web clients are created lazily, once the endpoint is resolved.
// Handlers call ensureClients() before using them; it resolves exactly once and
// caches the promise so concurrent calls share the same initialization.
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

// --- Login ---
document.getElementById('login-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const username = document.getElementById('login-username').value;
    const password = document.getElementById('login-password').value;
    const statusDiv = document.getElementById('login-status');

    // Make a unary gRPC-Web call: AuthService::Authenticate.
    const request = new proto.shoddyraid.AuthenticateRequest();
    request.setUsername(username);
    request.setPassword(password);

    authService.authenticate(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Authentication failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Authenticated successfully.';
            // Show auth management and pool browsing sections.
            document.getElementById('auth-management').style.display = '';
            document.getElementById('pool-browsing').style.display = '';
            document.getElementById('login-screen').style.display = 'none';
        }
    });
});

// --- Create User ---
document.getElementById('create-user-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const username = document.getElementById('create-user-username').value;
    const password = document.getElementById('create-user-password').value;
    const statusDiv = document.getElementById('create-user-status');

    const request = new proto.shoddyraid.CreateUserRequest();
    request.setUsername(username);
    request.setPassword(password);

    authService.createUser(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'User created.';
        }
    });
});

// --- Create Group ---
document.getElementById('create-group-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const name = document.getElementById('create-group-name').value;
    const statusDiv = document.getElementById('create-group-status');

    const request = new proto.shoddyraid.CreateGroupRequest();
    request.setName(name);

    authService.createGroup(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Group created.';
        }
    });
});

// --- Set Groups for User ---
document.getElementById('set-groups-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const username = document.getElementById('set-groups-username').value;
    const groupNames = document.getElementById('set-groups-groupnames').value.split(',').map(s => s.trim()).filter(s => s.length > 0);
    const statusDiv = document.getElementById('set-groups-status');

    const request = new proto.shoddyraid.SetGroupsForUserRequest();
    request.setUsername(username);
    for (const gn of groupNames) {
        request.addGroupNames(gn);
    }

    authService.setGroupsForUser(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Groups set.';
        }
    });
});

// --- Get Groups for User ---
document.getElementById('get-groups-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const username = document.getElementById('get-groups-username').value;
    const statusDiv = document.getElementById('get-groups-status');

    const request = new proto.shoddyraid.GetGroupsForUserRequest();
    request.setUsername(username);

    authService.getGroupsForUser(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Groups: ' + JSON.stringify(response.getGroupNamesList());
        }
    });
});

// --- Set User Permissions ---
document.getElementById('set-user-perms-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const username = document.getElementById('set-user-perms-username').value;
    const bitmask = parseInt(document.getElementById('set-user-perms-bitmask').value) || 0;
    const statusDiv = document.getElementById('set-user-perms-status');

    const request = new proto.shoddyraid.SetUserPermissionsRequest();
    request.setUsername(username);
    request.setPermissionsBitmask(bitmask);

    authService.setUserPermissions(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Permissions set.';
        }
    });
});

// --- Get User Permissions ---
document.getElementById('get-user-perms-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const username = document.getElementById('get-user-perms-username').value;
    const statusDiv = document.getElementById('get-user-perms-status');

    const request = new proto.shoddyraid.GetUserPermissionsRequest();
    request.setUsername(username);

    authService.getUserPermissions(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Effective permissions: ' + response.getEffectivePermissionsBitmask().toString(2);
        }
    });
});

// --- Change Password ---
document.getElementById('change-password-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const username = document.getElementById('change-password-username').value;
    const oldPassword = document.getElementById('change-password-old').value;
    const newPassword = document.getElementById('change-password-new').value;
    const statusDiv = document.getElementById('change-password-status');

    const request = new proto.shoddyraid.ChangePasswordRequest();
    request.setUsername(username);
    request.setOldPassword(oldPassword);
    request.setNewPassword(newPassword);

    authService.changePassword(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Password changed.';
        }
    });
});

// --- Set Group Permissions ---
document.getElementById('set-group-perms-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const name = document.getElementById('set-group-perms-name').value;
    const bitmask = parseInt(document.getElementById('set-group-perms-bitmask').value) || 0;
    const statusDiv = document.getElementById('set-group-perms-status');

    const request = new proto.shoddyraid.SetGroupPermissionsRequest();
    request.setName(name);
    request.setPermissionsBitmask(bitmask);

    authService.setGroupPermissions(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Group permissions set.';
        }
    });
});

// --- Get Group Permissions ---
document.getElementById('get-group-perms-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    await ensureClients();
    const name = document.getElementById('get-group-perms-name').value;
    const statusDiv = document.getElementById('get-group-perms-status');

    const request = new proto.shoddyraid.GetGroupPermissionsRequest();
    request.setName(name);

    authService.getGroupPermissions(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Group permissions: ' + response.getPermissionsBitmask().toString(2);
        }
    });
});

// --- Pool Info ---
document.getElementById('pool-info-btn').addEventListener('click', async () => {
    await ensureClients();
    const statusDiv = document.getElementById('pool-info-status');

    const request = new proto.shoddyraid.InfoRequest();

    poolService.info(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
            return;
        }

        // Summarize each disk as a plain object for display.
        const disks = response.getDisksList().map((d) => ({
            path: d.getPath(),
            size: d.getSize(),
            block_size: d.getBlockSize(),
            serial: d.getSerial() || null,
        }));

        statusDiv.textContent = 'Pool info: total_disks=' + response.getTotalDisks() +
            ', usable=' + response.getUsablePoolBytes() +
            ', superblocks=' + response.getTotalSuperblocks() +
            ', disks=' + JSON.stringify(disks);
    });
});

// --- List Directory ---
document.getElementById('browse-btn').addEventListener('click', async () => {
    await ensureClients();
    const path = document.getElementById('browse-path').value;
    const statusDiv = document.getElementById('browse-status');
    const treeDiv = document.getElementById('browse-tree');

    const request = new proto.shoddyraid.ListDirectoryRequest();
    // path is slash-separated (e.g. "a/b"); add each component as a path_components field.
    for (const component of path.split('/')) {
        if (component.length > 0) {
            request.addPathComponents(component);
        }
    }

    poolService.listDirectory(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
            treeDiv.innerHTML = '';
        } else {
            statusDiv.textContent = 'Directory listed.';
            treeDiv.innerHTML = '';
            for (const entry of response.getEntriesList()) {
                const item = document.createElement('div');
                item.textContent = entry.getIsDir() ? '[dir] ' + entry.getName() : '[file] ' + entry.getName() + ' (size=' + entry.getFileSize() + ', hash=' + entry.getStoredHash() + ')';
                treeDiv.appendChild(item);
            }
        }
    });
});

// --- File Metadata ---
document.getElementById('metadata-btn').addEventListener('click', async () => {
    await ensureClients();
    const path = document.getElementById('metadata-path').value;
    const statusDiv = document.getElementById('metadata-status');

    const request = new proto.shoddyraid.FileMetadataRequest();
    for (const component of path.split('/')) {
        if (component.length > 0) {
            request.addPathComponents(component);
        }
    }

    poolService.fileMetadata(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Metadata: hash=' + response.getStoredHash() + ', size=' + response.getFileSize() + ', superblocks=' + JSON.stringify(response.getSuperblockIdsList());
        }
    });
});

// --- Read File Status ---
document.getElementById('status-btn').addEventListener('click', async () => {
    await ensureClients();
    const path = document.getElementById('status-path').value;
    const resultDiv = document.getElementById('status-result');

    const request = new proto.shoddyraid.ReadFileStatusRequest();
    for (const component of path.split('/')) {
        if (component.length > 0) {
            request.addPathComponents(component);
        }
    }

    poolService.readFileStatus(request, {}, (err, response) => {
        if (err) {
            resultDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            resultDiv.textContent = 'Status: hash_match=' + response.getWholeFileHashMatch() +
                ', unrecoverable=' + JSON.stringify(response.getUnrecoverableSuperblocksList()) +
                ', aborted=' + response.getAbortedAndDeleted() +
                ', size=' + response.getFileSize();
        }
    });
});

// --- Download File ---
document.getElementById('download-btn').addEventListener('click', async () => {
    await ensureClients();
    const path = document.getElementById('download-path').value;
    const statusDiv = document.getElementById('download-status');

    const request = new proto.shoddyraid.ReadFileRequest();
    for (const component of path.split('/')) {
        if (component.length > 0) {
            request.addPathComponents(component);
        }
    }

    // Server-streaming gRPC-Web call: PoolService::ReadFile.
    // grpcwebtext mode supports server-streaming; the stream emits data chunks
    // then a final chunk carrying status fields.
    const stream = poolService.readFile(request, {});
    let totalBytes = 0;
    let finalStatus = null;

    stream.on('data', (response) => {
        totalBytes += response.getData().length;
        if (response.getFinal()) {
            finalStatus = response;
        }
        // Append chunk data to a download buffer (placeholder: collect).
    });

    stream.on('status', (status) => {
        // status carries code, details, metadata.
    });

    stream.on('end', () => {
        if (finalStatus) {
            statusDiv.textContent = 'Download complete: bytes=' + totalBytes +
                ', hash_match=' + finalStatus.getWholeFileHashMatch() +
                ', unrecoverable=' + JSON.stringify(finalStatus.getUnrecoverableSuperblocksList()) +
                ', aborted=' + finalStatus.getAbortedAndDeleted();
        } else {
            statusDiv.textContent = 'Download complete: bytes=' + totalBytes + ' (no final status chunk)';
        }
    });
});