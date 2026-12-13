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

/** Runs git in `cwd` without forwarding git's progress or hints to stderr. */
function runGit(cwd, ...args) {
    return execFileSync('git', ['-C', cwd, ...args], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
}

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

/** Canonical upstream repository from which official Apache Ignite release tags are fetched on fork targets. */
const APACHE_REPO_URL = 'https://github.com/apache/ignite.git';

/**
 * Adds to each removed deprecated declaration when the annotation that deprecates it was last changed: the commit and the
 * first release that contains it. When a description has no annotation location (for example from a five-column report), no
 * blame hint is guessed from the declaration line. A shallow checkout first fetches the full history of the target commit
 * and the release tags of apache/ignite, ignoring any local tags of a fork. A repository without release tags gives no
 * release. A hint that cannot be computed is left out.
 *
 * @param repo Checkout of the target branch.
 * @param targetRepo Full name of the target repository, such as `apache/ignite`.
 * @param apacheRepoUrl Upstream URL supplying official Apache Ignite release tags when `targetRepo` is a fork.
 */
function addDeprecationHints(findings, repo, targetRepo, core, apacheRepoUrl = APACHE_REPO_URL) {
    const removed = findings.filter(f => f.kind === 'deprecated-removal' && /:\d+$/.test(f.deprecation));

    if (removed.length === 0)
        return;

    const git = (...args) => runGit(repo, ...args).trim();
    const releaseTags = tags => tags.split('\n').filter(t => /^\d+\.\d+\.\d+$/.test(t));

    try {
        const shallow = git('rev-parse', '--is-shallow-repository') === 'true';
        const tagNamespace = targetRepo === 'apache/ignite' ? 'refs/tags' : 'refs/apache-tags';

        if (targetRepo === 'apache/ignite') {
            if (shallow)
                git('fetch', '--quiet', '--unshallow', '--force', '--tags', 'origin', git('rev-parse', 'HEAD'));
        }
        else {
            if (shallow)
                git('fetch', '--quiet', '--unshallow', '--no-tags', 'origin', git('rev-parse', 'HEAD'));

            git('fetch', '--quiet', '--force', '--no-tags', apacheRepoUrl, 'refs/tags/*:refs/apache-tags/*');
        }

        const listTags = (...extra) => releaseTags(
            git('for-each-ref', '--sort=version:refname', '--format=%(refname:strip=2)', ...extra, tagNamespace)
        );
        const released = listTags().length > 0;
        const hints = new Map();

        for (const f of removed) {
            const where = f.deprecation;

            if (!hints.has(where)) {
                const [, file, line] = /^(.*):(\d+)$/.exec(where);
                const sha = git('blame', '-w', '-C', '--porcelain', '-L', `${line},${line}`, 'HEAD', '--', file).split(' ')[0];
                const date = git('log', '-1', '--format=%as', sha);
                const release = listTags('--contains', sha)[0];

                hints.set(where, `deprecated in ${sha.slice(0, 10)} on ${date}`
                    + (release ? `, first release ${release}` : released ? ', not released yet' : ''));
            }

            f.hint = hints.get(where);
        }
    }
    catch (e) {
        core.warning(`Could not find when the removed declarations were deprecated: ${e.message}`);
    }
}

/**
 * Runs after both builds are described.
 *
 * @param steps Outcomes of the workflow steps, in their order.
 * @param workspace Directory with the merge and base checkouts and their descriptions.
 * @param apacheRepoUrl Upstream URL for official Apache Ignite release tags on fork targets.
 */
async function evaluatePr({ core, context, steps, workspace = '.', apacheRepoUrl = APACHE_REPO_URL }) {
    const pr = context.payload.pull_request;
    const read = f => fs.existsSync(path.join(workspace, f)) ? fs.readFileSync(path.join(workspace, f), 'utf8') : '';
    const git = (dir, ...args) => runGit(path.join(workspace, dir), ...args);

    const resultFile = path.join(workspace, 'result.json');
    let res = { outcome: 'error', step: failedStep(steps) };

    try {
        if (!res.step) {
            const findings = compare(read('base.txt'), read('merge.txt'));
            const checkOnly = findings.length > 0 && changesOnlyCheck(git);

            if (!checkOnly)
                addDeprecationHints(findings, path.join(workspace, 'base'), pr.base.repo.full_name, core, apacheRepoUrl);

            const rfcs = checkOnly ? NO_RFC : findRfc(findings, { pr, git, workspace });

            res = decide(findings, rfcs, checkOnly);
        }

        writeResultFile(resultFile, res);
    }
    catch (e) {
        core.error(e.stack || String(e));

        res = { outcome: 'error', step: 'report' };
        writeResultFile(resultFile, res);
    }

    const links = { headRepoUrl: pr.head.repo.html_url, headSha: pr.head.sha, baseRepoUrl: pr.base.repo.html_url, baseRef: pr.base.ref };

    await core.summary.addRaw(render(res, links, { bytes: SUMMARY_BYTES })).write();

    if (FAILED.includes(res.outcome))
        core.setFailed(`${title(res)}. See the job summary.`);
    else if (res.outcome !== 'clean')
        core.warning(`${title(res)}. See the job summary for the detected changes.`, { title: title(res) });
}

module.exports = { evaluatePr };
