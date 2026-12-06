// shoddy-raid web interface SPA frontend.
// Talks DIRECTLY to the daemon via gRPC-Web (no web server HTTP proxy bridge).
// The generated client stubs (auth_grpc_web_pb.js, pool_grpc_web_pb.js) and
// the protobuf message classes (auth_pb.js, pool_pb.js) use CommonJS require()
// import style; they must be bundled/resolved at build time (Browserify/Webpack)
// into a static JS file the browser consumes. Here we load them as plain scripts
// (the bundler resolves the require() imports at compile time).

// --- Daemon endpoint configuration ---
// The browser connects to the daemon endpoint directly. The endpoint is set by
// the user (or auto-discovered via the UDP beacon; placeholder: manual set).
const DAEMON_ENDPOINT = "http://127.0.0.1:9000"; // placeholder: configurable/discovered

// --- Clients ---
// Create the gRPC-Web clients to the daemon's AuthService and PoolService.
// The generated stubs export proto.shoddyraid.AuthServiceClient and
// proto.shoddyraid.PoolServiceClient (CommonJS require style).
const authService = new proto.shoddyraid.AuthServiceClient(DAEMON_ENDPOINT, null, null);
const poolService = new proto.shoddyraid.PoolServiceClient(DAEMON_ENDPOINT, null, null);

// --- Login ---
document.getElementById('login-form').addEventListener('submit', (e) => {
    e.preventDefault();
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
document.getElementById('create-user-form').addEventListener('submit', (e) => {
    e.preventDefault();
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
document.getElementById('create-group-form').addEventListener('submit', (e) => {
    e.preventDefault();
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
document.getElementById('set-groups-form').addEventListener('submit', (e) => {
    e.preventDefault();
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
document.getElementById('get-groups-form').addEventListener('submit', (e) => {
    e.preventDefault();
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
document.getElementById('set-user-perms-form').addEventListener('submit', (e) => {
    e.preventDefault();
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
document.getElementById('get-user-perms-form').addEventListener('submit', (e) => {
    e.preventDefault();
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
document.getElementById('change-password-form').addEventListener('submit', (e) => {
    e.preventDefault();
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
document.getElementById('set-group-perms-form').addEventListener('submit', (e) => {
    e.preventDefault();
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
document.getElementById('get-group-perms-form').addEventListener('submit', (e) => {
    e.preventDefault();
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
document.getElementById('pool-info-btn').addEventListener('click', () => {
    const statusDiv = document.getElementById('pool-info-status');

    const request = new proto.shoddyraid.InfoRequest();

    poolService.info(request, {}, (err, response) => {
        if (err) {
            statusDiv.textContent = 'Failed: code=' + err.code + ', message=' + err.message;
        } else {
            statusDiv.textContent = 'Pool info: total_disks=' + response.getTotalDisks() +
                ', usable=' + response.getUsablePoolBytes() +
                ', superblocks=' + response.getTotalSuperblocks() +
                ', disks=' + JSON.stringify(response.getDisksList().map(d => ({path: d.getPath(), size: d.getSize(), block_size: d.getBlockSize(), serial: d.getSerial() || null}));
        }
    });
});

// --- List Directory ---
document.getElementById('browse-btn').addEventListener('click', () => {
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
document.getElementById('metadata-btn').addEventListener('click', () => {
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
document.getElementById('status-btn').addEventListener('click', () => {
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
document.getElementById('download-btn').addEventListener('click', () => {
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