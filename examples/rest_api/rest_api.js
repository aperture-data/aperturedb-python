/* A small browser example for ApertureDB 1.0. Binary response values stay raw. */
const MAX_RESPONSE_BYTES = 64 * 1024 * 1024;
const utf8 = bytes => new TextDecoder('utf-8', { fatal: true }).decode(bytes);
const ascii = value => Uint8Array.from(value, character => character.charCodeAt(0));
const matches = (bytes, offset, expected) => offset + expected.length <= bytes.length &&
    expected.every((byte, index) => bytes[offset + index] === byte);

function find(bytes, expected, start) {
    for (let offset = start; offset <= bytes.length - expected.length; ++offset) {
        if (matches(bytes, offset, expected)) return offset;
    }
    throw new Error('Incomplete multipart response.');
}

function decodeMultipart(bytes, contentType, arraySize, blobCount) {
    const match = contentType.match(/;\s*boundary=(?:"([^"]+)"|([^;\s]+))/i);
    const boundary = match && (match[1] || match[2]);
    if (!boundary || boundary.length > 70 || !/^[\x21-\x7e]+$/.test(boundary)) {
        throw new Error('Invalid multipart boundary.');
    }
    const delimiter = ascii(`--${boundary}`);
    const crlf = ascii('\r\n');
    let offset = 0, json;
    const blobs = [];
    while (true) {
        if (!matches(bytes, offset, delimiter)) throw new Error('Invalid multipart delimiter.');
        offset += delimiter.length;
        if (matches(bytes, offset, ascii('--'))) {
            offset += 2;
            if (matches(bytes, offset, crlf)) offset += 2;
            if (json === undefined || blobs.length !== blobCount || offset !== bytes.length) throw new Error('Incomplete multipart response.');
            return { json, blobs };
        }
        if (!matches(bytes, offset, crlf)) throw new Error('Invalid multipart separator.');
        offset += 2;
        const end = find(bytes, ascii('\r\n\r\n'), offset);
        if (end - offset > 16384) throw new Error('Multipart headers are too large.');
        const headers = {};
        for (const line of utf8(bytes.subarray(offset, end)).split('\r\n')) {
            const colon = line.indexOf(':');
            const key = line.slice(0, colon).trim().toLowerCase();
            if (colon <= 0 || key in headers) throw new Error('Invalid multipart header.');
            headers[key] = line.slice(colon + 1).trim();
        }
        offset = end + 4;
        if (json === undefined) {
            if (headers['content-type'] !== 'application/json') throw new Error('Expected JSON metadata first.');
            const jsonEnd = offset + arraySize;
            if (!matches(bytes, jsonEnd, crlf) ||
                ('content-length' in headers && headers['content-length'] !== String(arraySize))) {
                throw new Error('Invalid JSON byte count.');
            }
            json = JSON.parse(utf8(bytes.subarray(offset, jsonEnd)));
            if (!Array.isArray(json)) throw new Error('Expected a result array.');
            offset = jsonEnd + 2;
        } else {
            if (headers['content-type'] !== 'application/octet-stream' || !/^\d+$/.test(headers['content-length'] || '')) {
                throw new Error('Binary parts require an exact Content-Length.');
            }
            const size = Number(headers['content-length']);
            if (!Number.isSafeInteger(size) || size > bytes.length - offset) throw new Error('Incomplete binary part.');
            blobs.push(bytes.subarray(offset, offset + size));
            offset += size;
            if (!matches(bytes, offset, crlf)) throw new Error('Incomplete binary part.');
            offset += 2;
        }
    }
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
    if (value('Version') !== '3') throw new Error('Expected ApertureDB protocol version 3.');
    const type = headers.get('content-type') || '';
    if (!/^multipart\/mixed(?:\s*;|$)/i.test(type)) throw new Error('Expected a multipart response.');
    const outcome = value('Outcome');
    const code = value('Code');
    const header = { version: 3, status, outcome };
    if (status === 200) {
        if (outcome !== 'applied' || code !== null) throw new Error('Invalid success header.');
    } else {
        if (status < 400 || status > 599 || !code || !/^[a-z0-9_]+$/.test(code) ||
            !['applied', 'rolled_back', 'rejected', 'unknown'].includes(outcome)) {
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
    return { header, ...decodeMultipart(bytes, type, uint('Array-Size'), count) };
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
    const body = new FormData();
    const array = JSON.stringify(query);
    body.append('query', array);
    for (const file of blobs) {
        body.append('blobs', new Blob([file], { type: 'application/octet-stream' }), 'blobs');
    }
    const headers = { 'ApertureDB-Version': '3',
        'ApertureDB-Array-Size': String(new TextEncoder().encode(array).byteLength), 'ApertureDB-Blob-Count': String(blobs.length) };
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
        const info = failure?.info || (header.code === 'write_unconfirmed'
            ? 'Check whether your changes were saved before retrying.' : header.code.replaceAll('_', ' '));
        const message = failure ? 'Command [' + failure.command_index + '] · ' + info : info;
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
if (typeof module !== 'undefined') module.exports = { decodeMultipart, decodeReply, postQuery, checkReply };
