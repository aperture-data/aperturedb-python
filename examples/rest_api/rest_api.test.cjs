const test = require('node:test');
const assert = require('node:assert/strict');
const { decodeReply, checkReply, postQuery } = require('./rest_api.js');
const type = 'application/json';
const ok = { version: 4, status: 200, outcome: 'completed' };
const array = ' [{"FindBlob":{"status":0,"name":"é"}}] \n';
function headers(count = 0) {
    return new Headers({ 'Content-Type': type, 'ApertureDB-Version': '4',
        'ApertureDB-Outcome': ok.outcome, 'ApertureDB-Array-Size': String(Buffer.byteLength(array)),
        'ApertureDB-Blob-Count': String(count) });
}
function body(blobs = [], json = array, counts = []) {
    const parts = [Buffer.from(json)];
    for (const [index, blob] of blobs.entries()) {
        const binary = Buffer.isBuffer(blob);
        const data = binary ? blob : Buffer.from(JSON.stringify(blob));
        const size = Buffer.alloc(8);
        const tail = Buffer.alloc(8);
        size.writeBigInt64BE(BigInt(binary ? data.length : -data.length));
        tail.writeBigUInt64BE(BigInt(counts[index] ?? data.length));
        parts.push(size, data, tail);
    }
    return Buffer.concat(parts);
}
test('raw binary data, embedded control bytes, and empty blobs', () => {
    const blobs = [Buffer.from([0, 255, 13, 10]), Buffer.from('\r\n--example\r\ninside blob'), Buffer.alloc(0)];
    const reply = decodeReply(body(blobs), headers(blobs.length), 200);
    assert.equal(reply.json[0].FindBlob.status, 0);
    assert.deepEqual(reply.blobs.map(value => [...value]), blobs.map(value => [...value]));
});
test('keeps failed and partial blob positions and validates successful byte counts', () => {
    const error = { status: -1, info: 'Échec' };
    const last = Buffer.from('last');
    const bytes = body([error, Buffer.from('a\0'), last], array, [Buffer.byteLength(JSON.stringify(error)), 1, 4]);
    const reply = decodeReply(bytes, headers(3), 200);
    assert.deepEqual(reply.blobs, [error, { status: -1, info: 'Incomplete blob', successful_bytes: 1, size: 2 }, last]);
    assert.throws(() => decodeReply(body([{}]), headers(1), 200), /Invalid blob error/);
    assert.throws(() => decodeReply(body([last], array, [5]), headers(1), 200), /Invalid successful byte count/);
});
test('validates the version, byte sizes, blob count and record framing', () => {
    for (const [name, value] of [['Version', '3'], ['Array-Size', String(array.length)],
        ['Blob-Count', '1'], ['Blob-Count', '-1'], ['Outcome', 'unknown'], ['Command-Index', '0']]) {
        const h = headers();
        h.set('ApertureDB-' + name, value);
        assert.throws(() => decodeReply(body(), h, 200));
    }
    assert.throws(() => decodeReply(body().subarray(0, body().length - 8), headers(), 200));
    const wrongType = headers();
    wrongType.set('Content-Type', 'text/plain');
    assert.throws(() => decodeReply(body(), wrongType, 200), /application\/json/);
    assert.throws(() => decodeReply(Buffer.concat([body(), Buffer.from(' ')]), headers(), 200), /Trailing/);
    const data = body([Buffer.from('a')]);
    for (const size of [0n, 2n, 2n ** 60n, -(2n ** 63n)]) {
        const malformed = Buffer.from(data);
        malformed.writeBigInt64BE(size, Buffer.byteLength(array));
        assert.throws(() => decodeReply(malformed, headers(1), 200));
    }
    const error = { status: -1, info: 'failed' };
    const length = Buffer.byteLength(JSON.stringify(error));
    for (const count of [0, length - 1, length + 1]) {
        assert.throws(() => decodeReply(body([error], array, [count]), headers(1), 200), /Invalid blob error/);
    }
    assert.throws(() => decodeReply(data.subarray(0, -1), headers(1), 200));
});
test('requires completed on success and a failure outcome on errors', () => {
    const h = headers();
    for (const outcome of ['rejected', 'blocked', 'failed', 'rolled_back', 'stalled', 'unknown']) {
        h.set('ApertureDB-Outcome', outcome);
        assert.throws(() => decodeReply(body(), h, 200), /Invalid success/);
        h.set('ApertureDB-Code', 'test_error');
        assert.equal(decodeReply(body(), h, 500).header.outcome, outcome);
        h.delete('ApertureDB-Code');
    }
    for (const outcome of ['completed', 'applied', 'retrieved', 'skipped', 'committed']) {
        h.set('ApertureDB-Outcome', outcome);
        if (outcome !== 'completed') assert.throws(() => decodeReply(body(), h, 200), /Invalid success/);
        h.set('ApertureDB-Code', 'test_error');
        assert.throws(() => decodeReply(body(), h, 500), /Invalid error/);
        h.delete('ApertureDB-Code');
    }
});
test('a blocked upload retains earlier results and reports the input blob index', () => {
    const query = [{ FindBlob: { blobs: true } }, { AddBlob: { class: 'File' } }];
    const results = [{ FindBlob: { status: 0, returned: 1, blobs_start: 0 } },
        { AddBlob: { status: -1, info: 'Missing upload.', blob_index: 0 } }];
    const json = JSON.stringify(results);
    const h = headers(1);
    h.set('ApertureDB-Array-Size', String(Buffer.byteLength(json)));
    h.set('ApertureDB-Outcome', 'blocked');
    h.set('ApertureDB-Code', 'input_unavailable');
    const reply = decodeReply(body([Buffer.from('first')], json), h, 422);
    assert.throws(() => checkReply(query, reply), { command_index: 1, status: -1, query_status: 422,
        code: 'input_unavailable', outcome: 'blocked', blob_index: 0, reply });
    assert.deepEqual(reply.json, results);
    assert.deepEqual(reply.blobs, [Buffer.from('first')]);
});
test('a stalled query warns that writes committed', () => {
    const h = headers();
    h.set('ApertureDB-Array-Size', '2');
    h.set('ApertureDB-Outcome', 'stalled');
    h.set('ApertureDB-Code', 'result_unavailable');
    const reply = decodeReply(body([], '[]'), h, 500);
    assert.throws(() => checkReply([{ AddEntity: { class: 'Record' } }], reply),
        { outcome: 'stalled', query_status: 500, message: /writes committed.*Do not repeat the write/ });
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
    const uploads = [Buffer.from('a'), Buffer.alloc(0), Buffer.from([0, 255])];
    const query = uploads.map(() => ({ AddBlob: { class: 'Piñata' } }));
    const h = headers();
    h.set('ApertureDB-Array-Size', '2');
    h.set('ApertureDB-Code', 'write_unconfirmed');
    h.set('ApertureDB-Outcome', 'unknown');
    const fetch = t.mock.method(globalThis, 'fetch', async (_, options) => {
        assert.equal(options.headers['ApertureDB-Version'], '4');
        assert.equal(options.headers['ApertureDB-Array-Size'], String(Buffer.byteLength(JSON.stringify(query))));
        assert.equal(options.headers['ApertureDB-Blob-Count'], String(uploads.length));
        assert.equal(options.headers['Content-Type'], 'application/json');
        assert.equal(options.headers.Authorization, 'Bearer token');
        const data = Buffer.from(await options.body.arrayBuffer());
        assert.deepEqual(data, body(uploads, JSON.stringify(query)));
        return new Response(body([], '[]'), { status: 500, headers: h });
    });
    const reply = await postQuery('/api/', query, uploads, 'token');
    assert.throws(() => checkReply(query, reply), { code: 'write_unconfirmed', outcome: 'unknown', query_status: 500 });
    assert.equal(fetch.mock.callCount(), 1);
});
test('uses plain JSON for zero blobs, including the dimension headers', async t => {
    const query = [{ FindBlob: { blobs: false } }];
    t.mock.method(globalThis, 'fetch', async (_, options) => {
        assert.equal(options.headers['Content-Type'], 'application/json');
        assert.equal(options.headers['ApertureDB-Blob-Count'], '0');
        assert.equal(options.headers['ApertureDB-Array-Size'], String(options.body.size));
        assert.equal(await options.body.text(), JSON.stringify(query));
        return new Response(array, { status: 200, headers: headers() });
    });
    assert.deepEqual(await postQuery('/api/', query, []), { header: ok, json: JSON.parse(array), blobs: [] });
});
