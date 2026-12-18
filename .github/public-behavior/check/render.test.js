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
const { test } = require('node:test');
const { render } = require('./render.js');
const { decide } = require('./outcome.js');
const { fileResult } = require('./result-file.js');
const { NO_RFC } = require('./rfc.js');
const { CONTRACT, DEPRECATED } = require('./test-fixtures.js');

test('PR data cannot escape code formatting', () => {
    const res = {
        outcome: 'rfc-missing', rfcs: [], invalidNames: [],
        findings: [{ ...CONTRACT, key: 'x ``` @someone [link](https://evil)', after: '````' }],
        badLinks: [{ path: 'rfcs/`@someone`.md', reason: 'name' }],
    };
    const md = render(res, {});

    assert.ok(md.includes('`rfcs/@someone.md`'), md);
    assert.ok(md.includes('`````diff\n+ x ``` @someone [link](https://evil): ```` (A.java:1)\n`````'), md);
});

test('PR data containing closing details tags cannot escape the collapsed diff block', () => {
    const res = {
        outcome: 'rfc-missing', rfcs: [], invalidNames: [], badLinks: [],
        findings: [{ ...CONTRACT, key: 'x ``` </details>', after: '```` [link](https://evil)' }],
    };
    const md = render(res, {}, { collapse: true });

    assert.ok(md.includes(
        '<details>\n'
        + '<summary>Detected changes (1 shown; <code>-</code> target branch, <code>+</code> this PR)</summary>\n\n'
        + '`````diff\n+ x ``` </details>: ```` [link](https://evil) (A.java:1)\n`````\n'
        + '</details>'
    ), md);
});

test('a changed declaration shows its old and new values and, once, its location in the PR', () => {
    const changed = { ...CONTRACT, before: 'Boolean, default true', after: 'Boolean, default false' };
    const md = render({ outcome: 'rfc-missing', findings: [changed], rfcs: [], invalidNames: [], badLinks: [] }, {});

    assert.ok(md.includes('- system property IGNITE_NEW: Boolean, default true\n+ system property IGNITE_NEW: Boolean, default false (A.java:1)'),
        md);
});

test('a long list of linked RFCs shows links to the target branch and the number omitted', () => {
    const linked = Array.from({ length: 21 }, (_, i) => `rfcs/IGNITE-${i}-y.md`);
    const res = fileResult(decide([CONTRACT], { ...NO_RFC, linked }));
    const md = render(res, { baseRepoUrl: 'https://github.com/owner/stand', baseRef: 'release/docs' });

    assert.ok(md.includes('(https://github.com/owner/stand/blob/release/docs/rfcs/IGNITE-7-y.md)'), md);
    assert.ok(md.includes('only part of the RFC list (1 more).'), md);
});

test('a failed description says who fixes it: the PR for its merge, the target branch for itself', () => {
    const merge = render({ outcome: 'error', step: 'merge' }, {});
    const base = render({ outcome: 'error', step: 'base' }, {});

    assert.ok(merge.includes('If the PR does not compile, fix it.') && merge.includes('`.github/public-behavior/describe`'), merge);
    assert.ok(base.includes('the check needs a fix on the target branch'), base);
});

test('a removed deprecated declaration is marked, and the review warning explains it', () => {
    const md = render({ outcome: 'review', findings: [DEPRECATED], rfcs: [], invalidNames: [], badLinks: [] }, {});

    assert.ok(md.includes('- system property IGNITE_EVICTION_PERMITS: Integer, deprecated [deprecated] (A.java:1)'), md);
    assert.ok(md.includes('check when it was deprecated'), md);
});

test('a long report in the comment is cut, keeps the location of a cut line and points to the check summary', () => {
    const findings = Array.from({ length: 30 }, (_, i) => ({ ...CONTRACT, key: 'k' + i, after: 'x'.repeat(i === 0 ? 1000 : 1) }));
    const res = { outcome: 'rfc-missing', findings, moreFindings: 5, rfcs: [], invalidNames: [], badLinks: [] };
    const md = render(res, { runUrl: 'https://run' }, { lines: 10, lineChars: 250 });
    const cut = md.split('\n').find(l => l.startsWith('+ k0'));

    assert.ok(cut.length === 250 && cut.endsWith('x... (A.java:1)'), cut);
    assert.ok(md.includes('+ k9: x') && !md.includes('+ k10: x'), md);
    assert.ok(md.includes('25 more changes are not shown here.'), md);
    assert.ok(md.includes('[check summary](https://run)'), md);
});

test('collapsing the changes wraps only the diff block in details and shows the displayed change count', () => {
    const changed = { ...CONTRACT, key: 'k0', before: 'old', after: 'new' };
    const added = { ...CONTRACT, key: 'k1', after: 'added' };
    const extra = { ...CONTRACT, key: 'k2', after: 'omitted' };
    const res = { outcome: 'rfc-found', findings: [changed, added, extra], moreFindings: 2,
        rfcs: [{ path: 'rfcs/IGNITE-1-x.md', source: 'pr' }], invalidNames: [], badLinks: [] };
    const md = render(res, { headRepoUrl: 'https://github.com/fork/ignite', headSha: 'abc', runUrl: 'https://run' },
        { lines: 3, collapse: true });

    assert.ok(!md.includes('Detected changes (`-` target branch, `+` this PR):'), md);
    assert.ok(md.indexOf('RFC: [rfcs/IGNITE-1-x.md]') < md.indexOf('<details>'), md);
    assert.ok(md.includes(
        '<details>\n'
        + '<summary>Detected changes (2 shown; <code>-</code> target branch, <code>+</code> this PR)</summary>\n\n'
        + '```diff\n- k0: old\n+ k0: new (A.java:1)\n+ k1: added (A.java:1)\n```\n'
        + '</details>\n\n'
        + '3 more changes are not shown here.\n\n'
        + 'See the [check summary](https://run).'
    ), md);
});

test('a cut line keeps the file name and line of a long location', () => {
    const location = 'modules/core/src/main/java/org/apache/ignite/internal/processors/cache/query/continuous/' +
        'CacheContinuousQueryEventBuffer.java:57';
    const line = l => render({ outcome: 'rfc-missing', findings: [{ ...CONTRACT, after: 'x'.repeat(1000), location: l }], rfcs: [],
        invalidNames: [], badLinks: [] }, {}, { lineChars: 250 }).split('\n').find(s => s.startsWith('+ '));

    assert.ok(line(location).endsWith(`(${location})`), line(location));
    assert.ok(line('a/'.repeat(100) + 'CacheContinuousQueryEventBuffer.java:57').endsWith('/CacheContinuousQueryEventBuffer.java:57)'),
        line('a/'.repeat(100) + 'CacheContinuousQueryEventBuffer.java:57'));
});

test('a location too long for result.json keeps its file name and line in the comment', () => {
    const location = 'modules/' + 'a/'.repeat(150) + 'CacheContinuousQueryEventBuffer.java:57';
    const res = fileResult(decide([{ ...CONTRACT, after: 'x'.repeat(1000), location }], NO_RFC));
    const line = render(res, {}, { lineChars: 250 }).split('\n').find(s => s.startsWith('+ '));

    assert.ok(location.length > 300 && line.endsWith('/CacheContinuousQueryEventBuffer.java:57)'), line);
});

test('the job summary shows long values in full and stops before its size limit', () => {
    const findings = Array.from({ length: 30 }, (_, i) => ({ ...CONTRACT, key: 'k' + i, after: 'x'.repeat(1000) }));
    const md = render({ outcome: 'rfc-missing', findings, rfcs: [], invalidNames: [], badLinks: [] }, {}, { bytes: 5000 });

    assert.ok(md.includes('+ k0: ' + 'x'.repeat(1000) + ' (A.java:1)') && Buffer.byteLength(md) <= 5000 + 100, md);
    assert.ok(md.includes('more changes are not shown here.') && !md.includes('check summary'), md);
});

test('a check that could not finish links its log in the comment', () => {
    const md = render({ outcome: 'error', step: 'result' }, { runUrl: 'https://run' });

    assert.ok(md.endsWith('The [check log](https://run) shows the cause.'), md);
});

test('a removed deprecated declaration shows when it was deprecated, and an experimental change is marked', () => {
    const hinted = { ...DEPRECATED, hint: 'deprecated in 0123456789 on 2020-01-01, first release 2.9.0' };
    const experimental = { ...CONTRACT, kind: 'experimental' };
    const md = render({ outcome: 'review', findings: [hinted, experimental], rfcs: [], invalidNames: [], badLinks: [] }, {});

    assert.ok(md.includes('Integer, deprecated [deprecated in 0123456789 on 2020-01-01, first release 2.9.0] (A.java:1)'), md);
    assert.ok(md.includes('+ system property IGNITE_NEW: Boolean, default false [experimental] (A.java:1)'), md);
});
