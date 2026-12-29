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
const { publishPrComment } = require('./publish-pr-comment.js');
const { FAILED, decide } = require('../outcome.js');
const { RESULT_BYTES, fileResult } = require('../result-file.js');
const { NO_RFC } = require('../rfc.js');
const { CONTRACT, APACHE } = require('../test-fixtures.js');

/** Directories of the result files, removed after the tests. */
const dirs = [];

after(() => dirs.forEach(d => fs.rmSync(d, { recursive: true, force: true })));

/**
 * GitHub API stub that keeps the PR comments.
 *
 * @param headSha Head commit of the open PR.
 * @param comments Comments that the PR already has.
 * @param runs Latest attempts of the runs of the check for the head commit: id, number, attempt, PR branch, status and
 *      conclusion.
 * @param attempts Earlier attempts of a run, by run id and attempt number: status and conclusion.
 * @param prs Open PRs from the checked branch, with number, target branch and optional creation time.
 * @return Stub whose failNext() makes the next comment call of a name fail: create, update or delete.
 */
function github({ headSha = 'abc', comments = [], runs = [], attempts = {}, prs = [{ number: 7, base: 'master' }] } = {}) {
    const calls = [];
    const commented = [];
    let id = 100;
    let failOnce;

    const call = (name, action) => async params => {
        if (name === failOnce) {
            failOnce = undefined;

            throw new Error(name + ' failed');
        }

        action(params);
    };

    const rest = {
        pulls: { list: 'pulls.list' },
        actions: {
            listWorkflowRuns: 'actions.listWorkflowRuns',
            getWorkflowRunAttempt: async ({ run_id, attempt_number }) => {
                const attempt = attempts[run_id]?.[attempt_number];

                if (!attempt)
                    throw new Error(`No attempt ${attempt_number} of run ${run_id}`);

                return { data: { status: 'completed', ...attempt } };
            },
        },
        issues: {
            listComments: 'issues.listComments',
            createComment: call('create', ({ issue_number, body }) => {
                calls.push('create');
                commented.push(issue_number);
                comments.push({ id: id++, body, user: { login: 'github-actions[bot]' } });
            }),
            updateComment: call('update', ({ comment_id, body }) => {
                calls.push('update ' + comment_id);
                comments.find(c => c.id === comment_id).body = body;
            }),
            deleteComment: call('delete', ({ comment_id }) => {
                calls.push('delete ' + comment_id);
                comments.splice(comments.findIndex(c => c.id === comment_id), 1);
            }),
        },
    };

    const paginate = async (route, params) => {
        if (route === rest.pulls.list)
            return prs.filter(p => p.base === params.base).map(p => ({
                number: p.number, created_at: p.created || '2026-01-01T10:00:00Z', head: { sha: headSha }, base: { ref: p.base, repo: APACHE },
            }));

        if (route === rest.issues.listComments)
            return comments;

        assert.strictEqual(route, rest.actions.listWorkflowRuns);

        return runs.map(r => ({
            id: r.id, run_number: r.number, run_attempt: r.attempt || 1, head_branch: r.branch || 'ignite-1',
            head_repository: { full_name: 'fork/ignite' }, status: r.status || 'completed', conclusion: r.conclusion || null,
        }));
    };

    return { rest, paginate, calls, comments, commented, failNext: name => { failOnce = name; } };
}

/**
 * Publishes the result of a check run for a fork PR, from the comment job run 900.
 *
 * @param res Result, text of result.json, or undefined for a missing file.
 * @param run Number, attempt, head commit and conclusion. By default the run succeeds unless its result fails the check.
 */
async function publishResult(gh, res, { number = 1, attempt = 1, headSha = 'abc', conclusion } = {}) {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pbc-'));
    const file = path.join(dir, 'result.json');

    dirs.push(dir);

    if (res !== undefined)
        fs.writeFileSync(file, typeof res === 'string' ? res : JSON.stringify(res));

    const context = {
        repo: { owner: 'apache', repo: 'ignite' },
        serverUrl: 'https://github.com',
        runId: 900,
        payload: {
            workflow_run: {
                id: number, run_number: number, run_attempt: attempt, workflow_id: 5, head_sha: headSha, head_branch: 'ignite-1',
                created_at: '2026-01-01T12:00:00Z',
                html_url: `https://github.com/apache/ignite/actions/runs/${number}`,
                conclusion: conclusion || (res?.outcome && !FAILED.includes(res.outcome) ? 'success' : 'failure'),
                head_repository: { owner: { login: 'fork' }, full_name: 'fork/ignite', html_url: 'https://github.com/fork/ignite' },
            },
        },
    };

    await publishPrComment({ github: gh, context, core: { info() {}, warning() {} }, resultFile: file, target: 'master' });
}

/** Results as the PR job writes them. */
const MISSING = fileResult(decide([CONTRACT], NO_RFC));
const FOUND = fileResult(decide([CONTRACT], { ...NO_RFC, files: ['rfcs/IGNITE-1-x.md'] }));
const CLEAN = fileResult({ outcome: 'clean' });
const MERGE_FAILED = fileResult({ outcome: 'error', step: 'merge' });

test('a clean PR gets no comment', async () => {
    const gh = github();

    await publishResult(gh, CLEAN);

    assert.deepStrictEqual(gh.calls, []);
});

test('the comment is replaced only when the result changes and says when all issues are resolved', async () => {
    const gh = github();

    await publishResult(gh, MISSING);
    await publishResult(gh, MISSING);

    assert.deepStrictEqual(gh.calls, ['create']);
    assert.ok(gh.comments[0].body.includes('RFC needed'));

    await publishResult(gh, FOUND);

    assert.deepStrictEqual(gh.calls, ['create', 'create', 'delete 100']);
    assert.ok(gh.comments[0].body.includes('[rfcs/IGNITE-1-x.md](https://github.com/fork/ignite/blob/abc/rfcs/IGNITE-1-x.md)'));

    await publishResult(gh, CLEAN);
    await publishResult(gh, CLEAN);

    assert.deepStrictEqual(gh.calls, ['create', 'create', 'delete 100', 'create', 'delete 101']);
    assert.ok(gh.comments[0].body.includes('All earlier issues are resolved.'));
});

test('a comment with detected changes collapses the diff block under details and keeps the summary link outside', async () => {
    const gh = github();

    await publishResult(gh, MISSING);

    const body = gh.comments[0].body;

    assert.ok(body.includes(
        '<details>\n'
        + '<summary>Detected changes (1 shown; <code>-</code> target branch, <code>+</code> this PR)</summary>\n\n'
        + '```diff\n+ system property IGNITE_NEW: Boolean, default false (A.java:1)\n```\n'
        + '</details>\n\n'
        + 'See the [check summary](https://github.com/apache/ignite/actions/runs/1/attempts/1).'
    ), body);
});

test('the same result on a new commit updates both links in the existing comment', async () => {
    const first = github();
    const next = github({ headSha: 'def', comments: first.comments });

    await publishResult(first, FOUND);
    await publishResult(next, FOUND, { number: 2, attempt: 2, headSha: 'def' });

    assert.deepStrictEqual(next.calls, ['update 100']);
    assert.ok(next.comments[0].body.includes('/blob/def/rfcs/IGNITE-1-x.md)'));
    assert.ok(next.comments[0].body.includes('/actions/runs/2/attempts/2)'));
});

test('comments of other users are kept', async () => {
    const gh = github({ comments: [{ id: 1, body: '<!-- ignite-public-behavior-changes', user: { login: 'someone' } }] });

    await publishResult(gh, MISSING);

    assert.deepStrictEqual(gh.calls, ['create']);
});

test('a result for an outdated PR head is ignored', async () => {
    const gh = github({ headSha: 'newer' });

    await publishResult(gh, MISSING);

    assert.deepStrictEqual(gh.calls, []);
});

test('a late result of an older run or attempt does not replace the result of a newer one', async () => {
    const olderRun = github();
    const olderAttempt = github();

    await publishResult(olderRun, FOUND, { number: 2 });
    await publishResult(olderRun, MISSING, { number: 1, attempt: 2 });
    await publishResult(olderAttempt, MERGE_FAILED, { number: 1, attempt: 2 });
    await publishResult(olderAttempt, MISSING, { number: 1, attempt: 1 });

    assert.deepStrictEqual([olderRun.calls, olderAttempt.calls], [['create'], ['create']]);
    assert.ok(olderRun.comments[0].body.includes('Review the RFC') && olderAttempt.comments[0].body.includes('Check could not finish'));
});

test('a late result of an earlier attempt does not comment on a PR that a later attempt found clean', async () => {
    const gh = github({ runs: [{ id: 1, number: 1, attempt: 2, conclusion: 'success' }] });

    await publishResult(gh, CLEAN, { number: 1, attempt: 2 });
    await publishResult(gh, MERGE_FAILED, { number: 1, attempt: 1 });

    assert.deepStrictEqual(gh.calls, []);
});

test('a late failed attempt does not comment when a later clean attempt is hidden behind a cancelled or queued one', async () => {
    for (const latest of [{ conclusion: 'cancelled' }, { status: 'queued' }]) {
        const gh = github({ runs: [{ id: 1, number: 1, attempt: 3, ...latest }], attempts: { 1: { 2: { conclusion: 'success' } } } });

        await publishResult(gh, MERGE_FAILED, { number: 1, attempt: 1 });

        assert.deepStrictEqual(gh.calls, []);
    }
});

test('the run itself and its earlier attempts in the list of runs are not newer results', async () => {
    const runs = [{ id: 1, number: 1, attempt: 2, conclusion: 'failure' }];
    const gh = github({ runs, attempts: { 1: { 1: { conclusion: 'success' } } } });

    await publishResult(gh, MISSING, { number: 1, attempt: 2 });

    assert.deepStrictEqual(gh.calls, ['create']);
});

test('a cancelled only attempt of a newer run does not keep the result of an older run from being published', async () => {
    const gh = github({ runs: [{ id: 2, number: 2, conclusion: 'cancelled' }] });

    await publishResult(gh, MISSING, { number: 1 });

    assert.deepStrictEqual(gh.calls, ['create']);
});

test('a new digest of the full result replaces the comment even when the shown changes are the same', async () => {
    const gh = github();

    await publishResult(gh, { ...MISSING, digest: 'a'.repeat(64) });
    await publishResult(gh, { ...MISSING, digest: 'a'.repeat(64) });
    await publishResult(gh, { ...MISSING, digest: 'b'.repeat(64) });

    assert.deepStrictEqual(gh.calls, ['create', 'create', 'delete 100']);
});

test('the comment goes to the PR into the target branch, not to a PR of the same branch into a release branch', async () => {
    const gh = github({ prs: [{ number: 8, base: 'ignite-2.17' }, { number: 7, base: 'master' }] });

    await publishResult(gh, MISSING);

    assert.deepStrictEqual(gh.commented, [7]);
});

test('a later PR opened from the same commit does not get the result of the closed PR', async () => {
    const gh = github({ prs: [{ number: 8, base: 'master', created: '2026-01-01T13:00:00Z' }] });

    await publishResult(gh, MISSING);

    assert.deepStrictEqual(gh.calls, []);
});

test('a missing, forged or too large result is a check that could not finish, with the log of the comment job', async () => {
    const forged = JSON.stringify({ ...MISSING, outcome: 'rfc-found' });

    const cases = [[undefined, 'failure'], [forged, 'success'], [JSON.stringify(MISSING) + ' '.repeat(RESULT_BYTES), 'failure']];

    for (const [res, conclusion] of cases) {
        const gh = github();

        await publishResult(gh, res, { conclusion });

        assert.ok(gh.comments[0].body.includes('Check could not finish'), gh.comments[0].body);
        assert.ok(gh.comments[0].body.includes('(https://github.com/apache/ignite/actions/runs/900)'), gh.comments[0].body);
    }
});

test('a result that contradicts how the run ended is a check that could not finish', async () => {
    const earlier = { id: 1, body: '<!-- ignite-public-behavior-changes state:x -->', user: { login: 'github-actions[bot]' } };
    const timedOut = github({ comments: [earlier] });
    const passed = github();

    await publishResult(timedOut, CLEAN, { conclusion: 'timed_out' });
    await publishResult(passed, MISSING, { conclusion: 'success' });

    for (const gh of [timedOut, passed])
        assert.ok(gh.comments[0].body.includes('Check could not finish') && !gh.comments[0].body.includes('resolved'), gh.comments[0].body);
});

test('a publisher retry without the artifact keeps the result of that attempt and cleans up old comments', async () => {
    const gh = github();

    await publishResult(gh, MISSING);
    gh.failNext('delete');
    await assert.rejects(publishResult(gh, FOUND, { number: 2 }), /delete failed/);
    const published = gh.comments[1];
    const body = published.body;

    await publishResult(gh, undefined, { number: 2, conclusion: 'success' });

    assert.deepStrictEqual(gh.comments.map(c => [c.id, c.body]), [[published.id, body]]);
});

test('a publisher retry can replace a download error with the result of the same attempt', async () => {
    const gh = github();

    await publishResult(gh, undefined, { conclusion: 'success' });
    await publishResult(gh, FOUND);

    assert.deepStrictEqual(gh.calls, ['create', 'create', 'delete 100']);
    assert.ok(gh.comments[0].body.includes('Review the RFC'));
});

test('a failed post keeps the earlier comment, and the next run replaces it with exactly one comment', async () => {
    const gh = github();

    await publishResult(gh, MISSING);
    gh.failNext('create');
    await assert.rejects(publishResult(gh, CLEAN));

    assert.ok(gh.comments.length === 1 && gh.comments[0].body.includes('RFC needed'), JSON.stringify(gh.comments));

    await publishResult(gh, CLEAN);

    assert.ok(gh.comments.length === 1 && gh.comments[0].body.includes('All earlier issues are resolved.'), JSON.stringify(gh.comments));
});

test('a failed delete leaves the new comment, and the next run keeps it and deletes the earlier one', async () => {
    const gh = github();

    await publishResult(gh, MISSING);
    gh.failNext('delete');
    await assert.rejects(publishResult(gh, CLEAN));

    assert.strictEqual(gh.comments.length, 2);

    await publishResult(gh, CLEAN);

    assert.deepStrictEqual(gh.comments.map(c => c.id), [101]);
    assert.ok(gh.comments[0].body.includes('All earlier issues are resolved.'), gh.comments[0].body);
});

test('a change back to an earlier result gets a new comment even if cleanup failed', async () => {
    const gh = github();

    await publishResult(gh, MISSING);
    gh.failNext('delete');
    await assert.rejects(publishResult(gh, FOUND, { number: 2 }));
    await publishResult(gh, MISSING, { number: 3 });

    assert.deepStrictEqual(gh.comments.map(c => c.id), [102]);
    assert.ok(gh.comments[0].body.includes('RFC needed'));
});

test('the largest result that result.json can carry fits in one GitHub comment', async () => {
    const gh = github();
    const name = i => `rfcs/IGNITE-${i}-` + '['.repeat(260 - `rfcs/IGNITE-${i}-.md`.length) + '.md';
    const long = '`'.repeat(5000);
    const findings = Array.from({ length: 150 }, (_, i) => ({ ...CONTRACT, key: i + long, after: long, location: long }));
    const files = Array.from({ length: 30 }, (_, i) => name(i));

    await publishResult(gh, fileResult(decide(findings, { ...NO_RFC, files })));

    assert.ok(gh.comments[0].body.includes('Review the RFC'), gh.comments[0].body.slice(0, 300));
    assert.ok(gh.comments[0].body.length <= 65536, String(gh.comments[0].body.length));
});
