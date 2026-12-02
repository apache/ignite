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

// Runs in the workflow_run job, which runs the code of the target branch and can write to the PR. It treats result.json of
// the PR job as untrusted data and renders the comment itself.

'use strict';

const crypto = require('crypto');
const fs = require('fs');
const { FAILED, RESULT_BYTES, validate } = require('./outcome.js');
const { title, render } = require('./render.js');

const MARKER = '<!-- ignite-public-behavior-changes';

/** Most lines of changes in the comment and characters in a line. The largest valid result then fits in one comment. */
const COMMENT_LIMITS = { lines: 100, lineChars: 250 };

/** Conclusions of the runs whose results are published. The comment workflow runs only for them. */
const PUBLISHED = ['success', 'failure', 'timed_out'];

/**
 * Finds the open PR into the target branch whose head is the commit that the run checked. The same branch may have another PR
 * into another branch, which the check does not run for.
 */
async function findPr(github, owner, repo, run, target) {
    const prs = await github.paginate(github.rest.pulls.list, {
        owner, repo, state: 'open', head: `${run.head_repository.owner.login}:${run.head_branch}`, base: target, per_page: 100,
    });

    return prs.find(p => p.head.sha === run.head_sha) || null;
}

/**
 * @param runs Runs of the check for the commit of the run.
 * @return Whether a newer run of the same PR, or a newer attempt of this run, has completed with a result to publish. Its
 *      comment job publishes that result instead. A newer run that is still in progress or was cancelled does not count.
 */
function newerResult(runs, run) {
    return runs.some(r => r.head_branch === run.head_branch && r.head_repository?.full_name === run.head_repository.full_name
        && r.status === 'completed' && PUBLISHED.includes(r.conclusion)
        && (r.id === run.id ? r.run_attempt > run.run_attempt : r.run_number > run.run_number));
}

/**
 * @return Result of the run, or null if result.json is missing, too large or invalid, or contradicts how the run ended: the
 *      PR job fails exactly when the result fails the check.
 */
function readResult(resultFile, run, core) {
    try {
        const size = fs.statSync(resultFile).size;

        if (size > RESULT_BYTES)
            throw new Error(`result.json has ${size} bytes, more than ${RESULT_BYTES}`);

        const res = validate(JSON.parse(fs.readFileSync(resultFile, 'utf8')));

        if (FAILED.includes(res.outcome) !== (run.conclusion !== 'success'))
            throw new Error(`the run ended with ${run.conclusion}, but its result is ${res.outcome}`);

        return res;
    }
    catch (e) {
        core.warning(`Treating ${run.html_url} as a check that could not finish: ${e.message}`);

        return null;
    }
}

/**
 * Keeps one bot comment on the PR that shows the result of the run. The comment is replaced when the result changes: the new
 * comment is posted before the earlier ones are deleted, so a failed call leaves a comment that the next run replaces. When
 * only the links change, the comment is edited, which notifies nobody.
 *
 * @param resultFile result.json of the PR job.
 * @param target Branch whose PRs the check runs for.
 */
async function publish({ github, context, core, resultFile, target }) {
    const { owner, repo } = context.repo;
    const run = context.payload.workflow_run;
    const pr = await findPr(github, owner, repo, run, target);

    if (!pr) {
        core.info(`No open PR into ${target} has head ${run.head_sha}; the result is outdated.`);

        return;
    }

    const { data: runs } = await github.rest.actions.listWorkflowRuns({
        owner, repo, workflow_id: run.workflow_id, head_sha: run.head_sha, event: 'pull_request', per_page: 100,
    });

    if (newerResult(runs.workflow_runs, run)) {
        core.info(`A newer run of ${run.head_sha} has completed; its comment job publishes its result.`);

        return;
    }

    const read = readResult(resultFile, run, core);
    const res = read || { outcome: 'error', step: 'result' };
    const links = {
        headRepoUrl: run.head_repository.html_url, headSha: run.head_sha, baseRepoUrl: pr.base.repo.html_url, baseRef: pr.base.ref,
        runUrl: read ? run.html_url : `${context.serverUrl}/${owner}/${repo}/actions/runs/${context.runId}`,
    };
    const state = `${MARKER} state:${crypto.createHash('sha256').update(JSON.stringify(res)).digest('hex').slice(0, 16)} -->`;

    const comments = await github.paginate(github.rest.issues.listComments, { owner, repo, issue_number: pr.number, per_page: 100 });
    const own = comments.filter(c => c.user?.login === 'github-actions[bot]' && c.body?.startsWith(MARKER));
    const current = own.find(c => c.body.startsWith(state));

    if (own.length === 0 && res.outcome === 'clean') {
        core.info(`PR #${pr.number} has no public behavior changes and no earlier comment.`);

        return;
    }

    const resolved = res.outcome === 'clean' ? ' All earlier issues are resolved.' : '';
    const body = state + '\n' + render(res, links, COMMENT_LIMITS) + resolved;

    if (!current) {
        await github.rest.issues.createComment({ owner, repo, issue_number: pr.number, body });

        core.info(`Posted "${title(res)}" on PR #${pr.number}.`);
    }
    else if (current.body !== body) {
        await github.rest.issues.updateComment({ owner, repo, comment_id: current.id, body });

        core.info(`Updated the links of the comment on PR #${pr.number}, which already shows this result.`);
    }
    else
        core.info(`The comment on PR #${pr.number} already shows this result.`);

    for (const c of own.filter(c => c !== current)) {
        await github.rest.issues.deleteComment({ owner, repo, comment_id: c.id });

        core.info(`Deleted an earlier comment on PR #${pr.number}.`);
    }
}

module.exports = { publish };
