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

// Entry point of the PR job, which builds PR code and has a read-only token: compares the descriptions of both builds, looks
// for the RFC, writes result.json for the job that comments on the PR and shows the report in the job summary.

'use strict';

const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');
const { compare } = require('../compare.js');
const { NO_RFC, rfcFiles, rfcLinks } = require('../rfc.js');
const { FAILED, decide } = require('../outcome.js');
const { title, render } = require('../render.js');
const { writeResultFile } = require('../result-file.js');

/** Files of the check. A PR that changes nothing else changes only how the check describes declarations. */
const CHECK_FILES = ['.github/public-behavior/', '.github/workflows/public-behavior-changes'];

/** Largest job summary in UTF-8 bytes, below the GitHub limit of 1 MiB for the summary of a step. */
const SUMMARY_BYTES = 1000 * 1000;

/**
 * @param steps Outcomes of the workflow steps, in their order. Steps are skipped when the PR changes no sources or after an
 *      earlier step failed.
 * @return Name of the first step that failed, or undefined.
 */
function failedStep(steps) {
    return Object.keys(steps).find(s => steps[s] !== 'success' && steps[s] !== 'skipped');
}

/** @return Whether the PR changes the files of the check and nothing else. */
function changesOnlyCheck(git) {
    const files = git('merge', 'diff', '--no-renames', '--name-only', '-z', 'HEAD^1', 'HEAD').split('\0').filter(Boolean);

    return files.length > 0 && files.every(f => CHECK_FILES.some(prefix => f.startsWith(prefix)));
}

/** Errors of a path that does not lead to a file, such as a too long name. Any other error stops the check. */
const NO_FILE = ['ENOENT', 'ENOTDIR', 'ENAMETOOLONG'];

/**
 * Looks for an RFC only when the PR changes the public contract: first among the files of the PR, then among the links in
 * its description.
 */
function findRfc(findings, { pr, git, workspace }) {
    if (!findings.some(f => f.kind === 'contract'))
        return NO_RFC;

    const rfcs = rfcFiles(git('merge', 'diff', '--no-renames', '--name-only', '--diff-filter=d', '-z', 'HEAD^1', 'HEAD', '--', 'rfcs/'));

    if (rfcs.files.length > 0)
        return rfcs;

    const onTarget = f => {
        try {
            return fs.statSync(path.join(workspace, 'base', f)).isFile();
        }
        catch (e) {
            if (NO_FILE.includes(e.code))
                return false;

            throw e;
        }
    };

    return { ...rfcs, ...rfcLinks(pr.body, pr.base.repo.full_name, onTarget) };
}

/**
 * Adds to each RFC file of the PR the blob of its text. The comment links the file at the commit it was written for, so the
 * digest of the result includes the blob, and the comment is replaced when the text changes.
 */
function withBlobs(res, git) {
    if (!res.rfcs)
        return res;

    return { ...res, rfcs: res.rfcs.map(r => r.source !== 'pr' ? r : { ...r, blob: git('merge', 'rev-parse', `HEAD:${r.path}`).trim() }) };
}

/**
 * Runs after both builds are described.
 *
 * @param steps Outcomes of the workflow steps, in their order.
 * @param workspace Directory with the merge and base checkouts and their descriptions.
 */
async function evaluatePr({ core, context, steps, workspace = '.' }) {
    const pr = context.payload.pull_request;
    const read = f => fs.existsSync(path.join(workspace, f)) ? fs.readFileSync(path.join(workspace, f), 'utf8') : '';
    const git = (dir, ...args) => execFileSync('git', ['-C', path.join(workspace, dir), ...args], { encoding: 'utf8' });

    const resultFile = path.join(workspace, 'result.json');
    let full = { outcome: 'error', step: failedStep(steps) };
    let res;

    try {
        if (!full.step) {
            const findings = compare(read('base.txt'), read('merge.txt'));
            const checkOnly = findings.length > 0 && changesOnlyCheck(git);
            const rfcs = checkOnly ? NO_RFC : findRfc(findings, { pr, git, workspace });

            full = withBlobs(decide(findings, rfcs, checkOnly), git);
        }

        res = writeResultFile(resultFile, full);
    }
    catch (e) {
        core.error(e.stack || String(e));

        full = { outcome: 'error', step: 'report' };
        res = writeResultFile(resultFile, full);
    }

    const links = { headRepoUrl: pr.head.repo.html_url, headSha: pr.head.sha, baseRepoUrl: pr.base.repo.html_url, baseRef: pr.base.ref };

    await core.summary.addRaw(render(full, links, { bytes: SUMMARY_BYTES })).write();

    if (FAILED.includes(res.outcome))
        core.setFailed(`${title(res)}. See the job summary.`);
    else if (res.outcome !== 'clean')
        core.warning(`${title(res)}. See the job summary for the detected changes.`, { title: title(res) });
}

module.exports = { evaluatePr };
