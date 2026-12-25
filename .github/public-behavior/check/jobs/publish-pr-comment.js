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

// Entry point of the comment job, which runs the code of the target branch and can write to the PR. It reads result.json of
// the PR job as untrusted data and renders the comment itself.

'use strict';

const { FAILED } = require('../outcome.js');
const { title, render } = require('../render.js');
const { fileResult, readResultFile } = require('../result-file.js');

const MARKER = '<!-- ignite-public-behavior-changes';

/** Marker of a bot comment: the run and attempt whose result the comment shows, and the start of the digest of the result. */
const MARKER_FIELDS = /^<!-- ignite-public-behavior-changes run:(\d+)\.(\d+) state:([0-9a-f]+) -->/;

/** Format of the comment: collapsed diff and bounded lines and line length, so the largest valid result fits in one comment. */
const COMMENT_OPTIONS = { lines: 100, lineChars: 250, collapse: true };

/**
 * Finds the open PR into the target branch whose head is the commit that the run checked. The same branch may have another PR
 * into another branch, or a new PR opened after the run started.
 */
async function findPr(github, owner, repo, run, target) {
    const prs = await github.paginate(github.rest.pulls.list, {
        owner, repo, state: 'open', head: `${run.head_repository.owner.login}:${run.head_branch}`, base: target, per_page: 100,
    });

    return prs.find(p => p.head.sha === run.head_sha && p.created_at <= run.created_at);
}

/** Conclusions of the runs whose results are published. The comment workflow runs only for them. */
const PUBLISHED = ['success', 'failure', 'timed_out'];

/** @return Run, attempt and state of a bot comment. A comment without them comes before any run. */
function marker(body) {
    const m = MARKER_FIELDS.exec(body);

    return m ? { run: Number(m[1]), attempt: Number(m[2]), state: m[3] } : { run: 0, attempt: 0, state: '' };
}

/** @return Whether the run and attempt of `a` come after those of `b`. */
function newer(a, b) {
    return a.run > b.run || (a.run === b.run && a.attempt > b.attempt);
}

/**
 * @return Whether a newer run of the same PR, or a newer attempt of this run, has completed with a result to publish. Such a
 *      result may need no comment, such as a clean one, so the comments of the PR do not show it. The list of runs shows only
 *      the latest attempt of each run, which may still run or be cancelled, so the earlier attempts are read one by one
 *      while they are newer than the run.
 */
async function newerResult(github, owner, repo, run) {
    const runs = await github.paginate(github.rest.actions.listWorkflowRuns, {
        owner, repo, workflow_id: run.workflow_id, head_sha: run.head_sha, event: 'pull_request', per_page: 100,
    });
    const ours = { run: run.run_number, attempt: run.run_attempt };
    const samePr = r => r.head_branch === run.head_branch && r.head_repository?.full_name === run.head_repository.full_name;

    for (const latest of runs.filter(samePr)) {
        for (let attempt = latest.run_attempt; attempt >= 1 && newer({ run: latest.run_number, attempt }, ours); attempt--) {
            const a = attempt === latest.run_attempt ? latest
                : (await github.rest.actions.getWorkflowRunAttempt({ owner, repo, run_id: latest.id, attempt_number: attempt })).data;

            if (a.status === 'completed' && PUBLISHED.includes(a.conclusion))
                return true;
        }
    }

    return false;
}

/**
 * @return Result of the run, or null if result.json cannot be read or contradicts how the run ended: the PR job fails exactly
 *      when the result fails the check.
 */
function readResult(resultFile, run, core) {
    try {
        const res = readResultFile(resultFile);

        if (FAILED.includes(res.outcome) !== (run.conclusion !== 'success'))
            throw new Error(`the run ended with ${run.conclusion}, but its result is ${res.outcome}`);

        return res;
    }
    catch (e) {
        core.warning(`Cannot use the check result from ${run.html_url}: ${e.message}`);

        return null;
    }
}

/**
 * Keeps one bot comment on the PR that shows the result of the run. A result never replaces the one of a newer run or attempt:
 * the marker of the comment shows a newer published result, and the runs of the commit show a newer one that needs no
 * comment. The comment is replaced when the result changes: the new comment is posted before the earlier ones are deleted, so
 * a failed call leaves a comment that the next run can clean up. A change to links or locations edits the existing comment.
 *
 * @param resultFile result.json of the PR job.
 * @param target Branch whose PRs the check runs for.
 */
async function publishPrComment({ github, context, core, resultFile, target }) {
    const { owner, repo } = context.repo;
    const run = context.payload.workflow_run;
    const pr = await findPr(github, owner, repo, run, target);

    if (!pr) {
        core.info(`No open PR into ${target} has head ${run.head_sha}; the result is outdated.`);

        return;
    }

    const read = readResult(resultFile, run, core);
    const res = read || fileResult({ outcome: 'error', step: 'result' });
    const ours = { run: run.run_number, attempt: run.run_attempt, state: res.digest.slice(0, 16) };

    const comments = await github.paginate(github.rest.issues.listComments, { owner, repo, issue_number: pr.number, per_page: 100 });
    const own = comments.filter(c => c.user?.login === 'github-actions[bot]' && c.body?.startsWith(MARKER));
    const last = own.at(-1); // GitHub lists comments in creation order.
    const previous = marker(last?.body);

    if (newer(previous, ours)) {
        core.info(`PR #${pr.number} already shows the result of a newer run than ${run.html_url}.`);

        return;
    }

    if (!last && res.outcome === 'clean') {
        core.info(`PR #${pr.number} has no public behavior changes and no earlier comment.`);

        return;
    }

    if (await newerResult(github, owner, repo, run)) {
        core.info(`A newer run of ${run.head_sha} has completed; its result stands.`);

        return;
    }

    const links = {
        headRepoUrl: run.head_repository.html_url, headSha: run.head_sha, baseRepoUrl: pr.base.repo.html_url, baseRef: pr.base.ref,
        runUrl: read ? `${run.html_url}/attempts/${run.run_attempt}` : `${context.serverUrl}/${owner}/${repo}/actions/runs/${context.runId}`,
    };
    // A publisher retry may lose access to the artifact after this attempt has already posted its result.
    const keepPublished = !read && previous.run === ours.run && previous.attempt === ours.attempt;
    const current = keepPublished || previous.state === ours.state ? last : null;
    const resolved = res.outcome === 'clean' ? ' All earlier issues are resolved.' : '';
    const body = `${MARKER} run:${ours.run}.${ours.attempt} state:${ours.state} -->\n` + render(res, links, COMMENT_OPTIONS) + resolved;

    if (!current) {
        await github.rest.issues.createComment({ owner, repo, issue_number: pr.number, body });

        core.info(`Posted "${title(res)}" on PR #${pr.number}.`);
    }
    else if (!keepPublished && current.body !== body) {
        await github.rest.issues.updateComment({ owner, repo, comment_id: current.id, body });

        core.info(`Updated the existing comment on PR #${pr.number}.`);
    }
    else
        core.info(`Kept the current comment on PR #${pr.number}.`);

    for (const c of own.filter(c => c !== current)) {
        await github.rest.issues.deleteComment({ owner, repo, comment_id: c.id });

        core.info(`Deleted an earlier comment on PR #${pr.number}.`);
    }
}

module.exports = { publishPrComment };
