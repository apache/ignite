/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

'use strict';

const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { test, after } = require('node:test');
const { decide } = require('./outcome.js');
const { RESULT_BYTES, fileResult, writeResultFile, readResultFile } = require('./result-file.js');
const { NO_RFC } = require('./rfc.js');
const { CONTRACT, DEPRECATED } = require('./test-fixtures.js');

/** Directory of the result files, removed after the tests. */
const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pbc-'));

after(() => fs.rmSync(dir, { recursive: true, force: true }));

/** @return Result read back from result.json with the given content, as the comment job reads it. */
function readBack(res) {
    const file = path.join(dir, 'result.json');

    fs.writeFileSync(file, typeof res === 'string' ? res : JSON.stringify(res));

    return readResultFile(file);
}

test('the comment job reads what the PR job writes', () => {
    const file = path.join(dir, 'written.json');
    const result = decide([CONTRACT, DEPRECATED], NO_RFC);

    writeResultFile(file, result);

    assert.deepStrictEqual(readResultFile(file), fileResult(result));
});

test('long lists of RFC files and long paths are cut to fit result.json after the outcome is decided', () => {
    const files = Array.from({ length: 21 }, (_, i) => `rfcs/IGNITE-${i}-x.md`);
    const found = fileResult(decide([CONTRACT], { ...NO_RFC, files }));
    const longLink = { path: 'rfcs/IGNITE-1-' + '€'.repeat(400) + '.md', reason: 'missing' };
    const missing = fileResult(decide([CONTRACT], { ...NO_RFC, badLinks: [longLink] }));

    assert.deepStrictEqual([found.outcome, found.rfcs.length, found.notShown], ['rfc-found', 20, 1]);
    assert.ok(missing.badLinks[0].path.endsWith('€...') && Buffer.byteLength(missing.badLinks[0].path) <= 260, missing.badLinks[0].path);
});

test('result.json keeps the findings that the comment shows, with their number, and fits its size limit', () => {
    const long = '€'.repeat(5000);
    const findings = Array.from({ length: 150 },
        (_, i) => ({ ...CONTRACT, area: long, key: i + long, before: long, after: long, location: long }));
    const res = fileResult(decide(findings, NO_RFC));

    assert.deepStrictEqual([res.findings.length, res.moreFindings, res.findings[0].after.length], [100, 50, 250]);
    assert.ok(res.findings[0].location.startsWith('...') && res.findings[0].location.length === 300, res.findings[0].location);
    assert.ok(Buffer.byteLength(JSON.stringify(res)) <= RESULT_BYTES, String(Buffer.byteLength(JSON.stringify(res))));
});

test('result.json lists the findings that need an RFC first, and carries the digest of the full result', () => {
    const removals = Array.from({ length: 100 }, (_, i) => ({ ...DEPRECATED, key: `k${i}` }));
    const res = fileResult(decide([...removals, { ...CONTRACT, key: 'z' }], NO_RFC));
    const other = fileResult(decide([...removals, { ...CONTRACT, key: 'z', after: 'other' }], NO_RFC));

    assert.deepStrictEqual([res.outcome, res.findings[0].key, res.moreFindings], ['rfc-missing', 'z', 1]);
    assert.notStrictEqual(res.digest, fileResult(decide([...removals, { ...CONTRACT, key: 'z' }, CONTRACT], NO_RFC)).digest);
    assert.notStrictEqual(res.digest, other.digest);
});

test('moving a declaration updates its location and keeps the same check result', () => {
    const before = fileResult(decide([CONTRACT], NO_RFC));
    const moved = fileResult(decide([{ ...CONTRACT, location: 'A.java:2' }], NO_RFC));

    assert.strictEqual(moved.findings[0].location, 'A.java:2');
    assert.strictEqual(moved.digest, before.digest);
});

test('results that the PR job could not write are rejected, and unknown fields are dropped', () => {
    const ok = fileResult(decide([CONTRACT], NO_RFC));
    const check = fileResult(decide([DEPRECATED], NO_RFC, true));
    const digest = ok.digest;

    assert.deepStrictEqual(readBack({ ...ok, comment: '@someone' }), ok);
    assert.deepStrictEqual(readBack(check), check);
    assert.deepStrictEqual(readBack({ outcome: 'error', step: 'rm -rf', digest }), { outcome: 'error', step: 'result', digest });
    assert.throws(() => readBack({ outcome: 'approved', digest }));
    assert.throws(() => readBack({ ...ok, digest: 'not a digest' }));
    assert.throws(() => readBack({ outcome: 'clean' }));
    assert.throws(() => readBack({ ...ok, findings: [{ ...CONTRACT, key: 'x\n### Approved' }] }));
    assert.throws(() => readBack({ ...ok, findings: [{ ...CONTRACT, after: 'x'.repeat(251) }] }));
    assert.throws(() => readBack({ ...ok, findings: Array.from({ length: 101 }, () => CONTRACT) }));
    assert.throws(() => readBack({ ...ok, outcome: 'rfc-found', rfcs: [{ path: 'rfcs/IGNITE-1-x.md)](https://evil', source: 'pr' }] }));
    assert.throws(() => readBack({ ...ok, outcome: 'rfc-found', rfcs: [{ path: 'rfcs/IGNITE-1-\ud800.md', source: 'pr' }] }),
        /Invalid result: rfcs/);
    assert.throws(() => readBack({ ...ok, outcome: 'rfc-name', invalidNames: ['rfcs/' + 'x'.repeat(300)] }));
    assert.throws(() => readBack({ ...ok, outcome: 'rfc-found', rfcs: [{ path: `rfcs/IGNITE-1-${'€'.repeat(90)}.md`, source: 'pr' }] }));
    assert.throws(() => readBack({ ...ok, outcome: 'review' }));
    assert.throws(() => readBack({ ...check, outcome: 'rfc-missing' }));
    assert.throws(() => readBack({ ...ok, outcome: 'rfc-found' }));
    assert.throws(() => readBack({ ...ok, notShown: 0 }));
});

test('a result.json larger than its limit is rejected before it is read', () => {
    assert.throws(() => readBack(JSON.stringify(fileResult(decide([CONTRACT], NO_RFC))) + ' '.repeat(RESULT_BYTES)), /more than/);
});

test('result.json carries experimental changes and the deprecation hint, and rejects a forged hint', () => {
    const hint = 'deprecated in 0123456789 on 2020-01-01, first release 2.9.0';
    const res = fileResult(decide([{ ...DEPRECATED, hint }, { ...CONTRACT, kind: 'experimental' }], NO_RFC));

    assert.deepStrictEqual([res.outcome, res.findings.map(f => [f.kind, f.hint])],
        ['review', [['deprecated-removal', hint], ['experimental', undefined]]]);
    assert.deepStrictEqual(readBack(res), res);
    assert.throws(() => readBack({ ...res, findings: [{ ...res.findings[0], hint: 'x\n### Approved' }] }));
});
