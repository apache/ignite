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

// result.json, which carries the result of the check from the PR job to the job that comments on the PR. It keeps what the
// comment shows. The comment job reads it as untrusted data: the PR job runs PR code, which can write any file.

'use strict';

const crypto = require('crypto');
const fs = require('fs');
const { RFC_NAME } = require('./rfc.js');

const KINDS = ['contract', 'deprecated-removal', 'experimental'];
const OUTCOMES = ['clean', 'review', 'check', 'rfc-found', 'rfc-name', 'rfc-missing', 'error'];
const NEEDS_RFC = ['rfc-found', 'rfc-name', 'rfc-missing'];
const STEPS = ['checkout', 'tests', 'java', 'base', 'merge', 'report', 'result'];
const LINK_PROBLEMS = ['name', 'missing'];
const DIGEST = /^[0-9a-f]{64}$/;

/** Longest list of RFC files or links in a result. A longer list is cut after the outcome is decided. */
const SHOWN_FILES = 20;

/** Most findings in result.json. The job summary includes more findings up to its own size limit. */
const SHOWN_FINDINGS = 100;

/** Longest texts of a finding in result.json. A longer text is cut, because a PR may declare a value of any length. */
const TEXT_CHARS = { key: 250, value: 250, location: 300, hint: 100 };

/** Largest result.json. The comment job checks the size before it reads the file. */
const RESULT_BYTES = 1 << 20;

/** Longest path of an RFC file in a result, in UTF-8 bytes: rfcs/ and a file name of at most 255 bytes. */
const PATH_BYTES = 260;

/** @return Whether a path fits {@link PATH_BYTES}. */
function fits(path) {
    return Buffer.byteLength(path) <= PATH_BYTES;
}

/** @return Path cut to {@link PATH_BYTES}, ending with an ellipsis if it was cut. */
function cutPath(path) {
    if (fits(path))
        return path;

    const prefix = Buffer.alloc(PATH_BYTES - 3);
    const written = prefix.write(path);

    return prefix.toString('utf8', 0, written) + '...';
}

/**
 * @return Result whose lists of RFC files and links are cut to {@link SHOWN_FILES}, with the number of entries left out,
 *      and whose paths of invalid names and links are cut to {@link PATH_BYTES}. A link in the PR description may name a
 *      path of any length.
 */
function cutLists(res) {
    const cut = { ...res };
    let notShown = 0;

    for (const shown of ['rfcs', 'invalidNames', 'badLinks']) {
        if (cut[shown]) {
            notShown += Math.max(0, cut[shown].length - SHOWN_FILES);
            cut[shown] = cut[shown].slice(0, SHOWN_FILES);
        }
    }

    if (cut.invalidNames)
        cut.invalidNames = cut.invalidNames.map(cutPath);

    if (cut.badLinks)
        cut.badLinks = cut.badLinks.map(l => ({ ...l, path: cutPath(l.path) }));

    return notShown > 0 ? { ...cut, notShown } : cut;
}

/** Source locations can move while the same changes still need review. */
function digest(res) {
    const text = JSON.stringify(res, (key, value) => key === 'location' || key === 'deprecation' ? undefined : value);

    return crypto.createHash('sha256').update(text).digest('hex');
}

/**
 * @return Result for result.json, which carries what the comment shows: {@link cutLists} applied, the first
 *      {@link SHOWN_FINDINGS} findings with the number of findings left out, and their texts cut to {@link TEXT_CHARS}. A
 *      location keeps its end, with the file name and the line.
 *      Findings that need an RFC come first, so that the comment shows why the outcome needs one. The digest of the full
 *      result tells the comment job whether the result changed beyond what result.json keeps.
 */
function shorten(res) {
    const cut = { ...cutLists(res), digest: digest(res) };

    if (!cut.findings || cut.findings.length === 0)
        return cut;

    const text = (s, max) => s === null || s.length <= max ? s : s.slice(0, max - 3) + '...';
    const end = (s, max) => s.length <= max ? s : '...' + s.slice(-(max - 3));
    const more = cut.findings.length - SHOWN_FINDINGS;
    const ordered = [...cut.findings.filter(f => f.kind === 'contract'), ...cut.findings.filter(f => f.kind !== 'contract')];

    cut.findings = ordered.slice(0, SHOWN_FINDINGS).map(f => ({
        kind: f.kind,
        key: text(f.key, TEXT_CHARS.key),
        before: text(f.before, TEXT_CHARS.value),
        after: text(f.after, TEXT_CHARS.value),
        location: end(f.location, TEXT_CHARS.location),
        ...(f.hint === undefined ? {} : { hint: text(f.hint, TEXT_CHARS.hint) }),
    }));

    return more > 0 ? { ...cut, moreFindings: more } : cut;
}

/**
 * Checks result.json as untrusted data: the PR job runs PR code, which can write any file.
 *
 * @return Result with only the fields that the PR job writes.
 * @throws Error If the PR job could not have written the result.
 */
function validate(res) {
    const str = (s, max) => typeof s === 'string' && s.length <= max && !/[\r\n\t]/.test(s);
    const opt = s => s === null || str(s, TEXT_CHARS.value);
    const path = s => typeof s === 'string' && fits(s);
    const list = (a, ok) => Array.isArray(a) && a.length <= SHOWN_FILES && a.every(x => x && ok(x));
    const fail = what => { throw new Error('Invalid result: ' + what); };

    if (!res || !OUTCOMES.includes(res.outcome))
        fail('outcome');

    if (typeof res.digest !== 'string' || !DIGEST.test(res.digest))
        fail('digest');

    if (res.outcome === 'error')
        return { outcome: 'error', step: STEPS.includes(res.step) ? res.step : 'result', digest: res.digest };

    if (res.outcome === 'clean')
        return { outcome: 'clean', digest: res.digest };

    if (!Array.isArray(res.findings) || res.findings.length === 0 || res.findings.length > SHOWN_FINDINGS || !res.findings.every(f => f
        && str(f.key, TEXT_CHARS.key) && opt(f.before) && opt(f.after)
        && (f.before !== null || f.after !== null) && KINDS.includes(f.kind) && str(f.location, TEXT_CHARS.location)
        && (f.hint === undefined || str(f.hint, TEXT_CHARS.hint))))
        fail('findings');

    const contract = res.findings.some(f => f.kind === 'contract');

    if (res.outcome === 'review' ? contract : NEEDS_RFC.includes(res.outcome) && !contract)
        fail('outcome');

    const rfc = r => path(r.path) && r.path.isWellFormed() && RFC_NAME.test(r.path) && ['pr', 'link'].includes(r.source);

    if (!list(res.rfcs, rfc) || (res.outcome === 'rfc-found') !== (res.rfcs.length > 0))
        fail('rfcs');

    if (!list(res.invalidNames, path) || (res.outcome === 'rfc-name') !== (res.invalidNames.length > 0))
        fail('invalidNames');

    if (!list(res.badLinks, l => path(l.path) && LINK_PROBLEMS.includes(l.reason)))
        fail('badLinks');

    for (const count of ['notShown', 'moreFindings']) {
        if (res[count] !== undefined && !(Number.isInteger(res[count]) && res[count] > 0))
            fail(count);
    }

    return {
        outcome: res.outcome,
        findings: res.findings.map(({ key, before, after, kind, location, hint }) =>
            ({ key, before, after, kind, location, ...(hint === undefined ? {} : { hint }) })),
        rfcs: res.rfcs.map(({ path, source }) => ({ path, source })),
        invalidNames: res.invalidNames,
        badLinks: res.badLinks.map(({ path, reason }) => ({ path, reason })),
        ...(res.notShown === undefined ? {} : { notShown: res.notShown }),
        ...(res.moreFindings === undefined ? {} : { moreFindings: res.moreFindings }),
        digest: res.digest,
    };
}

/** @return Result as result.json carries it. */
function fileResult(full) {
    return validate(shorten(full));
}

/** Writes the PR result for the comment job. */
function writeResultFile(file, full) {
    fs.writeFileSync(file, JSON.stringify(fileResult(full)));
}

/**
 * @return Result that result.json carries.
 * @throws Error If the file is missing, larger than {@link RESULT_BYTES} or not a result that the PR job could write.
 */
function readResultFile(file) {
    const size = fs.statSync(file).size;

    if (size > RESULT_BYTES)
        throw new Error(`result.json has ${size} bytes, more than ${RESULT_BYTES}`);

    return validate(JSON.parse(fs.readFileSync(file, 'utf8')));
}

module.exports = { RESULT_BYTES, fileResult, writeResultFile, readResultFile };
