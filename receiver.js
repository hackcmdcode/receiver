// receiver.js - Browser streaming download (no server disk writes)
const WebSocket = require('ws');
const http = require('http');
const net = require('net');
const path = require('path');
const crypto = require('crypto');
const { PassThrough } = require('stream');
const archiver = require('archiver'); // npm install archiver

const TRACKER_URL = 'wss://p2p-tracker-er37.onrender.com';
const LOCAL_PORT = process.env.PORT || 3000;

// ============== GUI HTML ==============
const GUI_HTML = `
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>P2P File Receiver</title>
<style>
    body { font-family: 'Segoe UI', sans-serif; background: #f0f2f5; padding: 2rem; }
    .container { max-width: 800px; margin: auto; background: white; padding: 2rem; border-radius: 12px; box-shadow: 0 4px 12px rgba(0,0,0,0.1); }
    button { padding: 0.6rem 1.4rem; border: none; border-radius: 6px; cursor: pointer; font-weight: 600; }
    button:disabled { opacity: 0.5; cursor: not-allowed; }
    .primary { background: #1a73e8; color: white; }
    .sender { cursor: pointer; padding: 0.8rem; border: 1px solid #ddd; border-radius: 8px; margin: 0.5rem 0; background: #fafafa; }
    .sender:hover, .sender.selected { background: #e8f0fe; border-color: #1a73e8; }
    .progress { background: #e0e0e0; height: 8px; border-radius: 4px; overflow: hidden; }
    .progress-fill { height: 100%; background: #1a73e8; }
    #status { margin: 1rem 0; font-weight: 500; }
    .hash { font-family: monospace; background: #f5f5f5; padding: 0.3rem 0.6rem; border-radius: 4px; }
    .file-progress { margin: 0.5rem 0; }
    .flex { display: flex; gap: 1rem; align-items: center; flex-wrap: wrap; }
    .download-link { display: inline-block; margin-top: 1rem; padding: 0.8rem 1.5rem; background: #1a73e8; color: white; text-decoration: none; border-radius: 6px; font-weight: 600; }
    .download-link:hover { background: #1557b0; }
</style>
</head>
<body>
<div class="container">
    <h1>📥 P2P File Receiver</h1>
    <div id="status">Disconnected</div>
    <div class="flex">
        <button id="connectBtn" class="primary">Connect to Tracker</button>
        <button id="refreshBtn" disabled>Refresh Senders</button>
    </div>
    <div id="senders" style="margin-top:1rem;"></div>
    <div id="progress" style="margin-top:1rem; display:none;">
        <h3>Download Progress</h3>
        <div id="progressBar" class="progress"><div id="progressFill" class="progress-fill" style="width:0%"></div></div>
        <div id="progressText">0%</div>
        <div id="fileList"></div>
        <div style="margin-top:0.5rem;"><strong>Master Hash:</strong> <span id="masterHash" class="hash"></span></div>
        <div id="downloadSpeed" style="margin-top:0.5rem;"></div>
        <div style="margin-top:1rem;"><a id="downloadLink" href="#" style="display:none;" class="download-link">⬇ Click here to download the file</a></div>
    </div>
</div>
<script>
    // Use secure WebSocket if on HTTPS
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const ws = new WebSocket(protocol + '//' + window.location.host);
    let selectedSenderId = null;
    let downloading = false;

    function setStatus(msg) { document.getElementById('status').textContent = msg; }

    ws.onmessage = e => {
        const msg = JSON.parse(e.data);
        if (msg.type === 'status') setStatus(msg.msg);
        else if (msg.type === 'senders') renderSenders(msg.senders);
        else if (msg.type === 'metadata') startDownload(msg);
        else if (msg.type === 'progress') updateProgress(msg);
        else if (msg.type === 'download_ready') {
            // Show download link
            const link = document.getElementById('downloadLink');
            link.href = msg.url;
            link.style.display = 'inline-block';
            link.textContent = '⬇ Download ' + msg.filename + ' (' + (msg.size / 1024 / 1024).toFixed(1) + ' MB)';
            setStatus('✅ Download ready');
            downloading = false;
            const btn = document.getElementById('downloadBtn');
            if (btn) btn.disabled = false;
        }
        else if (msg.type === 'complete') {
            setStatus('✅ Transfer finished');
        }
        else if (msg.type === 'error') {
            setStatus('❌ ' + msg.message);
            downloading = false;
            const btn = document.getElementById('downloadBtn');
            if (btn) btn.disabled = false;
        }
    };

    ws.onopen = () => {
        setStatus('Connected to server');
    };

    ws.onclose = () => {
        setStatus('Disconnected from server');
    };

    function renderSenders(list) {
        const div = document.getElementById('senders');
        div.innerHTML = '<h3>Available Senders</h3>';
        if (!list || !list.length) {
            div.innerHTML += '<p>No senders online. Please wait for a sender to register.</p>';
            return;
        }
        list.forEach(s => {
            const el = document.createElement('div');
            el.className = 'sender';
            el.innerHTML = '<strong>Sender</strong> – ' + s.files.length + ' files (' + (s.totalSize / 1024 / 1024).toFixed(1) + ' MB)<br><span class="hash">' + s.hash.substring(0,12) + '...</span>';
            el.onclick = () => {
                document.querySelectorAll('.sender').forEach(e => e.classList.remove('selected'));
                el.classList.add('selected');
                selectedSenderId = s.peerId;
            };
            div.appendChild(el);
        });
        if (list.length) {
            const btn = document.createElement('button');
            btn.className = 'primary';
            btn.id = 'downloadBtn';
            btn.textContent = '⬇ Download Selected';
            btn.onclick = () => {
                if (!selectedSenderId || downloading) return;
                downloading = true;
                btn.disabled = true;
                ws.send(JSON.stringify({ type: 'request_download', senderId: selectedSenderId }));
                setStatus('Requesting download...');
                // Hide old download link
                document.getElementById('downloadLink').style.display = 'none';
                // Show progress
                document.getElementById('progress').style.display = 'block';
            };
            div.appendChild(btn);
        }
    }

    function startDownload(meta) {
        document.getElementById('progress').style.display = 'block';
        document.getElementById('masterHash').textContent = meta.masterHash;
        let fileHTML = '';
        meta.files.forEach(f => {
            fileHTML += '<div class="file-progress"><strong>' + f.name + '</strong> (' + (f.size / 1024).toFixed(1) + ' KB)</div>';
        });
        document.getElementById('fileList').innerHTML = fileHTML;
        setStatus('Downloading...');
    }

    function updateProgress(data) {
        const pct = (data.received / data.total * 100).toFixed(1);
        document.getElementById('progressFill').style.width = pct + '%';
        document.getElementById('progressText').textContent = pct + '%';
        document.getElementById('downloadSpeed').textContent = (data.speed / 1024).toFixed(1) + ' KB/s';
    }

    document.getElementById('connectBtn').onclick = () => {
        ws.send(JSON.stringify({ type: 'connect_tracker' }));
        document.getElementById('connectBtn').disabled = true;
        document.getElementById('refreshBtn').disabled = false;
        setStatus('Connecting to tracker...');
    };
    document.getElementById('refreshBtn').onclick = () => {
        ws.send(JSON.stringify({ type: 'connect_tracker' }));
        setStatus('Refreshing senders...');
    };

    // Auto-connect on load
    document.getElementById('connectBtn').click();
</script>
</body>
</html>`;

// ============== HTTP server ==============
const server = http.createServer((req, res) => {
    // Handle download requests
    if (req.url.startsWith('/download/')) {
        const id = req.url.split('/')[2];
        const download = downloads.get(id);
        if (!download) {
            res.writeHead(404);
            res.end('Download not found or expired');
            return;
        }

        // Set headers for browser download
        const filename = download.filename || 'download.zip';
        res.writeHead(200, {
            'Content-Type': 'application/octet-stream',
            'Content-Disposition': `attachment; filename="${encodeURIComponent(filename)}"`,
            'Content-Length': download.totalSize
        });

        // Pipe the stream to response
        download.stream.pipe(res);

        // Clean up after download finishes or errors
        download.stream.on('end', () => {
            downloads.delete(id);
            console.log(`📥 Download ${id} completed`);
        });
        download.stream.on('error', (err) => {
            console.error(`Stream error for ${id}:`, err);
            downloads.delete(id);
        });

        // Handle client disconnect
        req.on('close', () => {
            if (!res.writableEnded) {
                download.stream.destroy();
                downloads.delete(id);
                console.log(`🚫 Download ${id} aborted by client`);
            }
        });
        return;
    }

    // Health check for Render
    if (req.url === '/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            status: 'ok',
            activeDownloads: downloads.size,
            trackerConnected: tracker !== null && tracker.readyState === WebSocket.OPEN,
            timestamp: new Date().toISOString()
        }));
        return;
    }

    // Default: serve GUI
    res.writeHead(200, { 'Content-Type': 'text/html' });
    res.end(GUI_HTML);
});

// ============== WebSocket server for GUI communication ==============
const localWSS = new WebSocket.Server({ server });
let gui = null;
const downloads = new Map(); // id -> { stream, totalSize, filename }

localWSS.on('connection', (ws) => {
    gui = ws;
    ws.on('message', (raw) => {
        try {
            const m = JSON.parse(raw);
            if (m.type === 'connect_tracker') connectTracker();
            else if (m.type === 'request_download') requestDownload(m.senderId);
        } catch (e) {
            console.error('Error processing message:', e);
        }
    });
    ws.on('close', () => { 
        gui = null; 
    });
});

// ============== Tracker connection with retry ==============
let tracker = null;
let reconnectAttempts = 0;
let reconnectTimer = null;

function connectTracker() {
    if (tracker) {
        tracker.close();
        tracker = null;
    }

    if (reconnectTimer) {
        clearTimeout(reconnectTimer);
        reconnectTimer = null;
    }

    console.log('🔄 Connecting to tracker...');
    const newTracker = new WebSocket(TRACKER_URL);

    newTracker.onopen = () => {
        tracker = newTracker;
        reconnectAttempts = 0;
        console.log('✅ Connected to tracker');
        newTracker.send(JSON.stringify({ type: 'register', peerType: 'receiver' }));
        if (gui) gui.send(JSON.stringify({ type: 'status', msg: 'Connected to tracker' }));
    };

    newTracker.onmessage = (e) => {
        try {
            const m = JSON.parse(e.data);
            if (m.type === 'available_senders') {
                if (gui) gui.send(JSON.stringify({ type: 'senders', senders: m.senders }));
            } else if (m.type === 'tcp_info') {
                startStreamDownload(m.host, m.port);
            } else if (m.type === 'registered') {
                console.log(`🔑 Registered with ID: ${m.peerId}`);
            }
        } catch (err) {
            console.error('Error parsing tracker message:', err);
        }
    };

    newTracker.onclose = () => {
        if (tracker === newTracker) tracker = null;
        console.log('⚠️ Tracker disconnected');
        if (gui) gui.send(JSON.stringify({ type: 'status', msg: 'Tracker disconnected' }));

        // Attempt to reconnect with exponential backoff
        const delay = Math.min(1000 * Math.pow(2, reconnectAttempts), 30000);
        reconnectAttempts++;
        console.log(`🔄 Reconnecting in ${delay/1000}s... (attempt ${reconnectAttempts})`);
        reconnectTimer = setTimeout(connectTracker, delay);
    };

    newTracker.onerror = (err) => {
        console.error('Tracker error:', err.message);
        // Close will be triggered
    };
}

function requestDownload(senderId) {
    if (tracker && tracker.readyState === WebSocket.OPEN) {
        tracker.send(JSON.stringify({ type: 'request_download', senderId }));
        console.log(`📤 Download requested from ${senderId}`);
    } else {
        if (gui) gui.send(JSON.stringify({ type: 'error', message: 'Tracker not connected' }));
        console.error('❌ Cannot request download: tracker not connected');
    }
}

// ============== Stream download to browser ==============
let client = null;
let files = [], masterHash = '', totalSize = 0, receivedOverall = 0;
let currentFileIndex = 0;
let speed = 0, lastReceived = 0, speedTimer = null;
let parsingHeader = true;
let currentChunkLength = 0;
let headerBuf = Buffer.alloc(0);
let currentFileBuffer = Buffer.alloc(0);
let bytesRemainingInFile = 0;
let downloadId = null;
let passthroughStream = null;
let zipArchive = null;

function startStreamDownload(host, port) {
    // Abort any existing download
    if (client) {
        client.destroy();
        client = null;
    }

    // Reset state
    files = [];
    masterHash = '';
    totalSize = 0;
    receivedOverall = 0;
    currentFileIndex = 0;
    parsingHeader = true;
    currentChunkLength = 0;
    headerBuf = Buffer.alloc(0);
    currentFileBuffer = Buffer.alloc(0);
    bytesRemainingInFile = 0;
    if (speedTimer) { clearInterval(speedTimer); speedTimer = null; }

    // Create a new download entry
    downloadId = crypto.randomBytes(8).toString('hex');
    passthroughStream = new PassThrough();

    console.log(`📥 Starting download ${downloadId} from ${host}:${port}`);

    client = net.createConnection({ host, port }, () => {
        console.log(`🔗 TCP connected to ${host}:${port}`);
        if (gui) gui.send(JSON.stringify({ type: 'status', msg: 'TCP connected, receiving...' }));
    });

    // Set timeout for the connection
    client.setTimeout(30000);
    client.on('timeout', () => {
        console.error('TCP connection timeout');
        client.destroy();
        if (gui) gui.send(JSON.stringify({ type: 'error', message: 'Connection timeout' }));
    });

    client.on('data', (chunk) => {
        if (!masterHash) {
            // Parse metadata line
            let str = chunk.toString();
            let idx = str.indexOf('\n');
            if (idx !== -1) {
                const metaLine = str.substring(0, idx);
                const rest = chunk.slice(idx + 1);
                try {
                    const meta = JSON.parse(metaLine);
                    files = meta.files;
                    masterHash = meta.masterHash;
                    totalSize = files.reduce((s, f) => s + f.size, 0);
                    receivedOverall = 0;
                    currentFileIndex = 0;
                    currentFileBuffer = Buffer.alloc(0);
                    if (files.length > 0) {
                        bytesRemainingInFile = files[0].size;
                    }

                    console.log(`📦 Metadata: ${files.length} files, ${(totalSize/1024/1024).toFixed(2)} MB`);

                    // Prepare download info
                    let filename;
                    if (files.length === 1) {
                        filename = files[0].name;
                    } else {
                        filename = 'download.zip';
                    }

                    // Store download entry
                    downloads.set(downloadId, {
                        stream: passthroughStream,
                        totalSize: totalSize,
                        filename: filename
                    });

                    // Send download URL to GUI
                    const url = `/download/${downloadId}`;
                    if (gui) {
                        gui.send(JSON.stringify({
                            type: 'download_ready',
                            url: url,
                            filename: filename,
                            size: totalSize
                        }));
                    }

                    // Start speed timer
                    startSpeedTimer();

                    // Process remaining data
                    if (rest.length > 0) processBinary(rest);

                    // If multiple files, we'll archive on the fly using archiver
                    if (files.length > 1) {
                        zipArchive = archiver('zip', { zlib: { level: 9 } });
                        zipArchive.pipe(passthroughStream);
                        // Handle zip errors
                        zipArchive.on('error', (err) => {
                            console.error('ZIP error:', err);
                            passthroughStream.destroy(err);
                        });
                    }

                    return;
                } catch (e) {
                    console.error('Failed to parse metadata:', e);
                    if (gui) gui.send(JSON.stringify({ type: 'error', message: 'Invalid metadata' }));
                    client.destroy();
                    return;
                }
            } else {
                // Incomplete metadata, wait for more
                return;
            }
        } else {
            processBinary(chunk);
        }
    });

    function processBinary(buf) {
        let offset = 0;
        while (offset < buf.length) {
            if (parsingHeader) {
                const remaining = 4 - headerBuf.length;
                const take = Math.min(remaining, buf.length - offset);
                headerBuf = Buffer.concat([headerBuf, buf.slice(offset, offset + take)]);
                offset += take;
                if (headerBuf.length >= 4) {
                    currentChunkLength = headerBuf.readUInt32BE(0);
                    headerBuf = Buffer.alloc(0);
                    parsingHeader = false;
                }
            }

            if (!parsingHeader && offset < buf.length) {
                const available = buf.length - offset;
                const needed = currentChunkLength - currentFileBuffer.length;
                const take = Math.min(available, needed);
                if (take > 0) {
                    const data = buf.slice(offset, offset + take);
                    currentFileBuffer = Buffer.concat([currentFileBuffer, data]);
                    receivedOverall += data.length;
                    offset += take;
                }

                if (currentFileBuffer.length >= currentChunkLength) {
                    const chunkData = currentFileBuffer;

                    // Handle file writing to stream
                    if (currentFileIndex < files.length) {
                        const fileInfo = files[currentFileIndex];
                        if (files.length === 1) {
                            // Single file: write directly to passthroughStream
                            passthroughStream.write(chunkData);
                        } else {
                            // Multiple files: accumulate per file then add to zip
                            if (!fileInfo._buffer) fileInfo._buffer = Buffer.alloc(0);
                            fileInfo._buffer = Buffer.concat([fileInfo._buffer, chunkData]);
                        }

                        bytesRemainingInFile -= chunkData.length;

                        // If file complete
                        if (bytesRemainingInFile <= 0) {
                            console.log(`✅ File ${fileInfo.name} (${fileInfo.size} bytes) ready`);

                            if (files.length > 1) {
                                // Add to zip archive
                                if (zipArchive) {
                                    zipArchive.append(fileInfo._buffer, { name: fileInfo.name });
                                    fileInfo._buffer = null; // free memory
                                }
                            }

                            currentFileIndex++;
                            if (currentFileIndex < files.length) {
                                bytesRemainingInFile = files[currentFileIndex].size;
                            } else {
                                // All files done
                                if (files.length > 1 && zipArchive) {
                                    zipArchive.finalize();
                                    zipArchive = null;
                                } else {
                                    // Single file: end stream
                                    passthroughStream.end();
                                }
                                stopSpeedTimer();
                                if (gui) gui.send(JSON.stringify({ type: 'complete' }));
                                client.end();
                                console.log('🎉 All files downloaded and streamed');
                            }
                        }
                    }

                    // Reset for next chunk
                    currentFileBuffer = Buffer.alloc(0);
                    parsingHeader = true;
                }
            }
        }
    }

    client.on('end', () => {
        stopSpeedTimer();
        if (gui && receivedOverall < totalSize) {
            gui.send(JSON.stringify({ type: 'error', message: 'Connection closed prematurely' }));
        }
        console.log(`📊 Download ended. Received ${receivedOverall} / ${totalSize} bytes`);
    });

    client.on('error', (err) => {
        console.error('TCP error:', err);
        stopSpeedTimer();
        if (gui) gui.send(JSON.stringify({ type: 'error', message: 'TCP error: ' + err.message }));
        if (passthroughStream) passthroughStream.destroy(err);
    });
}

function startSpeedTimer() {
    lastReceived = receivedOverall;
    speedTimer = setInterval(() => {
        speed = receivedOverall - lastReceived;
        lastReceived = receivedOverall;
        if (gui) {
            gui.send(JSON.stringify({
                type: 'progress',
                received: receivedOverall,
                total: totalSize,
                speed: speed
            }));
        }
        console.log(`⚡ Speed: ${(speed/1024).toFixed(1)} KB/s, Total: ${(receivedOverall/1024/1024).toFixed(2)} MB`);
    }, 1000);
}

function stopSpeedTimer() {
    if (speedTimer) {
        clearInterval(speedTimer);
        speedTimer = null;
    }
}

// ============== Start server ==============
server.listen(LOCAL_PORT, '0.0.0.0', () => {
    console.log(`🌐 Receiver running at http://0.0.0.0:${LOCAL_PORT}`);
    console.log(`   Health check: http://0.0.0.0:${LOCAL_PORT}/health`);
    if (process.env.NODE_ENV !== 'production') {
        openBrowser(`http://127.0.0.1:${LOCAL_PORT}`);
    }
});

function openBrowser(url) {
    const { exec } = require('child_process');
    const cmd = process.platform === 'darwin' ? `open ${url}` :
                process.platform === 'win32' ? `start "" "${url}"` :
                `xdg-open ${url}`;
    exec(cmd, (err) => { if (err) console.error('Browser open error:', err); });
}
