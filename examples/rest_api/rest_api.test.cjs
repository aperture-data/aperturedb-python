const test = require('node:test');
const assert = require('node:assert/strict');
const { decodeReply, checkReply, postQuery } = require('./rest_api.js');
const type = 'multipart/mixed; boundary="example"';
const ok = { version: 3, status: 200, outcome: 'applied' };
const array = ' [{"FindBlob":{"status":0,"name":"é"}}] \n';
function headers(count = 0) {
    return new Headers({ 'Content-Type': type, 'ApertureDB-Version': '3',
        'ApertureDB-Outcome': 'applied', 'ApertureDB-Array-Size': String(Buffer.byteLength(array)),
        'ApertureDB-Blob-Count': String(count) });
}
function body(blobs = [], json = array) {
    const parts = [Buffer.from('--example\r\nContent-Type: application/json\r\n\r\n' + json)];
    for (const blob of blobs) {
        parts.push(Buffer.from(`\r\n--example\r\nContent-Type: application/octet-stream\r\nContent-Length: ${blob.length}\r\n\r\n`), blob);
    }
    parts.push(Buffer.from('\r\n--example--\r\n'));
    return Buffer.concat(parts);
}
test('raw binary data, embedded boundaries, and empty blobs', () => {
    const blobs = [Buffer.from([0, 255, 13, 10]), Buffer.from('\r\n--example\r\ninside blob'), Buffer.alloc(0)];
    const reply = decodeReply(body(blobs), headers(blobs.length), 200);
    assert.equal(reply.json[0].FindBlob.status, 0);
    assert.deepEqual(reply.blobs.map(value => [...value]), blobs.map(value => [...value]));
});
test('validates the version, byte sizes, blob count and multipart framing', () => {
    for (const [name, value] of [['Version', '4'], ['Array-Size', String(array.length)],
        ['Blob-Count', '1'], ['Blob-Count', '-1'], ['Outcome', 'unknown'], ['Command-Index', '0']]) {
        const h = headers();
        h.set('ApertureDB-' + name, value);
        assert.throws(() => decodeReply(body(), h, 200));
    }
    assert.throws(() => decodeReply(body().subarray(0, body().length - 8), headers(), 200));
    const wrongLength = body().toString().replace('application/json', 'application/json\r\nContent-Length: 2');
    assert.throws(() => decodeReply(Buffer.from(wrongLength), headers(), 200), /Invalid JSON byte count/);
    const malformed = body([Buffer.from('a')]).toString();
    for (const replacement of ['Content-Length: 1000', 'Content-Length: 1\r\nContent-Length: 1']) {
        const bytes = Buffer.from(malformed.replace('Content-Length: 1', replacement));
        assert.throws(() => decodeReply(bytes, headers(1), 200));
    }
});
test('retains named rollback results and reports the failed position', () => {
    const query = [{ AddImage: {} }, { FindImage: {} }, { AddImage: {} }];
    const json = [{ AddImage: { status: 0 } }, { FindImage: { status: 3, info: 'No match.' } }, { AddImage: null }];
    const h = headers();
    const bytes = JSON.stringify(json);
    h.set('ApertureDB-Array-Size', String(Buffer.byteLength(bytes)));
    h.set('ApertureDB-Outcome', 'rolled_back');
    h.set('ApertureDB-Code', 'unexpected_count');
    const reply = decodeReply(body([], bytes), h, 409);
    assert.throws(() => checkReply(query, reply), { command_index: 1, status: 3, query_status: 409,
        code: 'unexpected_count', outcome: 'rolled_back', reply });
    assert.deepEqual(reply.json, json);
});
test('validates all positions before reporting an error and handles command zero', () => {
    const query = [{ AddImage: {} }, { FindImage: {} }];
    const json = [{ AddImage: { status: 2 } }, { FindImage: { status: 0 } }];
    const normal = { header: ok, json, blobs: [] };
    assert.equal(checkReply(query, normal), normal);
    const error = { status: 4, info: 'File unavailable.' };
    assert.throws(() => checkReply(query, { ...normal, json: [{ AddImage: error }, json[1]] }),
        { command_index: 0, status: 4, query_status: 200 });
    for (const bad of [json.slice(1), [...json].reverse(), [{ AddImage: error }, { FindImage: null }],
        [{ AddImage: { status: -1, info: ' ' } }, json[1]], {}]) {
        assert.throws(() => checkReply(query, { ...normal, json: bad }), /invalid response/);
    }
});
test('posts exact UTF-8 bytes and preserves an HTTP failure without replaying', async t => {
    const query = [{ AddBlob: { class: 'Piñata' } }];
    const h = headers();
    h.set('ApertureDB-Array-Size', '2');
    h.set('ApertureDB-Code', 'write_unconfirmed');
    h.set('ApertureDB-Outcome', 'unknown');
    const fetch = t.mock.method(globalThis, 'fetch', async (_, options) => {
        assert.equal(options.headers['ApertureDB-Array-Size'], String(Buffer.byteLength(JSON.stringify(query))));
        assert.equal(options.headers['ApertureDB-Blob-Count'], '1');
        assert.equal(options.body.get('query'), JSON.stringify(query));
        return new Response(body([], '[]'), { status: 500, headers: h });
    });
    const reply = await postQuery('/api/', query, [Buffer.from('a')], 'token');
    assert.throws(() => checkReply(query, reply), { code: 'write_unconfirmed', outcome: 'unknown', query_status: 500 });
    assert.equal(fetch.mock.callCount(), 1);
});
