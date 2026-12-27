/* A browser example for ApertureDB query protocol version 4. */
const PROTOCOL_VERSION = 4;
const MAX_RESPONSE_BYTES = 64 * 1024 * 1024;
const utf8 = bytes => new TextDecoder('utf-8', { fatal: true }).decode(bytes);

function decodeBody(bytes, arraySize, blobCount) {
    if (arraySize < 2 || arraySize + 16 * blobCount > bytes.byteLength) {
        throw new Error('Invalid response dimensions.');
    }
    const json = JSON.parse(utf8(bytes.subarray(0, arraySize)));
    if (!Array.isArray(json)) throw new Error('Expected a result array.');
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const blobs = [];
    let offset = arraySize;
    for (let i = 0; i < blobCount; ++i) {
        if (offset + 16 > bytes.byteLength) throw new Error('Incomplete blob record.');
        const length = view.getBigInt64(offset);
        offset += 8;
        const size = Number(length < 0n ? -length : length);
        if (!Number.isSafeInteger(size) || size > bytes.byteLength - offset - 8) {
            throw new Error('Invalid blob length.');
        }
        const payload = bytes.subarray(offset, offset + size);
        offset += size;
        const count = view.getBigUint64(offset);
        offset += 8;
        if (length < 0n) {
            if (size > 4096 || count !== -length) throw new Error('Invalid blob error record.');
            const error = JSON.parse(utf8(payload));
            if (error?.status !== -1 || typeof error.info !== 'string' || !error.info || Object.keys(error).length !== 2) {
                throw new Error('Invalid blob error.');
            }
            blobs.push(error);
        } else if (count > length) {
            throw new Error('Invalid successful byte count.');
        } else if (count < length) {
            blobs.push({ status: -1, info: 'Incomplete blob', successful_bytes: Number(count), size });
        } else {
            blobs.push(payload);
        }
    }
    if (offset !== bytes.byteLength) throw new Error('Trailing response bytes.');
    return { json, blobs };
}

const responseFields = new Set(['version', 'array-size', 'blob-count', 'outcome', 'code', 'expected-blobs', 'received-blobs']);

function decodeReply(bytes, headers, status) {
    for (const name of headers.keys()) {
        if (name.startsWith('aperturedb-') && !responseFields.has(name.slice('aperturedb-'.length))) {
            throw new Error('Unknown ApertureDB response field.');
        }
    }
    const value = name => headers.get('ApertureDB-' + name);
    const uint = name => {
        const raw = value(name);
        if (!/^\d{1,10}$/.test(raw) || Number(raw) > 0xffffffff) throw new Error('Invalid ' + name);
        return Number(raw);
    };
    if (value('Version') !== String(PROTOCOL_VERSION)) throw new Error('Unexpected ApertureDB protocol version.');
    const type = headers.get('content-type') || '';
    if (type.split(';')[0].trim().toLowerCase() !== 'application/json') throw new Error('Expected application/json.');
    const outcome = value('Outcome');
    const code = value('Code');
    const header = { version: PROTOCOL_VERSION, status, outcome };
    if (status === 200) {
        if (outcome !== 'completed' || code !== null) throw new Error('Invalid success header.');
    } else {
        if (!Number.isInteger(status) || status < 400 || status > 599 || !code || !/^[a-z0-9_]+$/.test(code) ||
            !['rejected', 'blocked', 'failed', 'rolled_back', 'stalled', 'unknown'].includes(outcome)) {
            throw new Error('Invalid error header.');
        }
        header.code = code;
    }
    if (code === 'blob_count_mismatch') {
        header.expected_blobs = uint('Expected-Blobs');
        header.received_blobs = uint('Received-Blobs');
    } else if (value('Expected-Blobs') !== null || value('Received-Blobs') !== null) {
        throw new Error('Unexpected blob diagnostics.');
    }
    const count = uint('Blob-Count');
    if (count >= 1 << 24) throw new Error('Invalid blob count.');
    return { header, ...decodeBody(bytes, uint('Array-Size'), count) };
}

async function readResponse(response) {
    const reader = response.body.getReader();
    const chunks = [];
    let size = 0;
    try {
        while (true) {
            const chunk = await reader.read();
            if (chunk.done) break;
            size += chunk.value.length;
            if (size > MAX_RESPONSE_BYTES) {
                await reader.cancel();
                throw new Error('Response exceeds this preview example\'s 64 MiB limit.');
            }
            chunks.push(chunk.value);
        }
    } finally {
        reader.releaseLock();
    }
    const bytes = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.length; }
    return decodeReply(bytes, response.headers, response.status);
}

async function postQuery(url, query, blobs, token) {
    const array = new TextEncoder().encode(JSON.stringify(query));
    const parts = [array];
    for (const file of blobs) {
        const payload = file instanceof Blob ? file : new Blob([file]);
        const length = new DataView(new ArrayBuffer(8));
        length.setBigInt64(0, BigInt(payload.size));
        // A complete upload has the same bytes for the signed length and unsigned trailer.
        parts.push(length, payload, length);
    }
    // Fetch computes Content-Length from the composed Blob.
    const body = new Blob(parts, { type: 'application/json' });
    const headers = { 'Content-Type': body.type, 'ApertureDB-Version': String(PROTOCOL_VERSION),
        'ApertureDB-Array-Size': String(array.byteLength), 'ApertureDB-Blob-Count': String(blobs.length) };
    if (token) headers.Authorization = `Bearer ${token}`;
    // Redirects can replay a write. Failed requests require an explicit user action.
    const response = await fetch(url, { method: 'POST', headers, body, redirect: 'error' });
    return readResponse(response);
}

function checkReply(query, reply) {
    const { header, json, blobs } = reply;
    const invalid = () => { throw new Error('The database returned an invalid response. Check your changes before retrying.'); };
    if (!Array.isArray(json) || !header ||
        (json.length !== query.length && (header.status === 200 || json.length || blobs.length))) invalid();
    let failure;
    json.forEach((entry, index) => {
        const [name] = Object.keys(query[index]);
        if (Object.keys(entry ?? {}).length !== 1 || !Object.hasOwn(entry, name)) invalid();
        const detail = entry[name];
        if (detail === null && header.status !== 200) return;
        if (!Number.isInteger(detail?.status) || 'command_index' in detail || 'code' in detail || 'outcome' in detail) invalid();
        if (detail.status < 0 || detail.status > 2) {
            if (typeof detail.info !== 'string' || !detail.info.trim()) invalid();
            failure ??= { ...detail, command_index: index };
        }
    });
    if (failure || header.status !== 200) {
        let message = failure ? 'Command [' + failure.command_index + '] · ' + failure.info
            : header.code.replaceAll('_', ' ');
        if (header.outcome === 'stalled') {
            message += '\nThe query executed and any writes committed. Retrieve results separately. Do not repeat the write.';
        } else if (header.outcome === 'unknown') {
            message += '\nCheck whether your changes were saved before retrying.';
        }
        throw Object.assign(new Error(message), failure,
            { query_status: header.status, outcome: header.outcome, code: header.code, reply });
    }
    return reply;
}

function setupExample() {
    let token = null, endpoint = '';
    const output = document.getElementById('output');
    const form = document.getElementById('addimage');
    const show = value => { output.textContent += `${typeof value === 'string' ? value : JSON.stringify(value, null, 2)}\n`; };
    const run = async (query, blobs = []) => checkReply(query, await postQuery(endpoint, query, blobs, token));
    const listImages = async () => {
        const options = { blobs: false, limit: 10, uniqueids: true };
        const { json: metadata } = await run([{ FindImage: options }]);
        show(metadata);
        const first = (metadata[0].FindImage.entities || [])[0];
        if (!first) return show('Upload an image to display a preview.');
        const find = { blobs: true, as_format: 'png', constraints: ['$_uniqueid', '==', first._uniqueid] };
        const reply = await run([{ FindImage: find }]);
        const preview = document.getElementById('preview');
        preview.replaceChildren();
        for (const bytes of reply.blobs) {
            if (bytes.status === -1) {
                show(bytes);
                continue;
            }
            const image = document.createElement('img');
            const url = URL.createObjectURL(new Blob([bytes], { type: 'image/png' }));
            image.onload = () => URL.revokeObjectURL(url);
            image.src = url;
            image.alt = 'Database image';
            preview.appendChild(image);
        }
    };
    document.getElementById('connect').addEventListener('submit', async event => {
        event.preventDefault();
        token = null;
        form.querySelector('button').disabled = true;
        output.textContent = '';
        try {
            endpoint = new URL(document.getElementById('endpoint').value, window.location.href).href;
            if (!endpoint.endsWith('/')) endpoint += '/';
            const { json: auth } = await run([{ Authenticate: {
                username: document.getElementById('username').value,
                password: document.getElementById('password').value } }]);
            token = auth[0].Authenticate.token;
            if (typeof token !== 'string' || !token.trim()) throw new Error('No session token returned.');
            show('Connected.');
            form.querySelector('button').disabled = false;
            await listImages();
        } catch (error) { show(error.message); }
    });
    form.addEventListener('submit', async event => {
        event.preventDefault();
        const button = form.querySelector('button');
        button.disabled = true;
        try {
            const file = document.getElementById('fileupload').files[0];
            if (!file) throw new Error('Select an image first.');
            const options = { class: document.getElementById('imageclass').value,
                properties: { rest_api_example_id: Date.now() } };
            show((await run([{ AddImage: options }], [file])).json);
            await listImages();
        } catch (error) { show(error.message); }
        finally { button.disabled = false; }
    });
}

if (typeof document !== 'undefined') document.addEventListener('DOMContentLoaded', setupExample);
if (typeof module !== 'undefined') module.exports = { decodeReply, postQuery, checkReply };
