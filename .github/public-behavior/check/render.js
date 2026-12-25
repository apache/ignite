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

// Markdown report of a validated result for the job summary and the PR comment. Everything that comes from the PR is formatted
// so that it cannot break out of its code span or block.

'use strict';

const { RFC_FORMAT, RFC_EXAMPLE } = require('./rfc.js');

const PROCESS_URL = 'https://github.com/apache/ignite/tree/master/rfcs';
const CONTRACT_URL = 'https://github.com/apache/ignite/blob/master/rfcs/IGNITE-29219-public-api-and-compatibility.md';
const CHANGING_URL = 'https://github.com/apache/ignite/blob/master/.github/public-behavior/README.md#changing-the-check';

/** @return Inline code that cannot break out of its backticks. */
function code(s) {
    return '`' + String(s).replace(/[`\r\n]/g, '') + '`';
}

/** @return Diff block whose fence is longer than any backtick run in the text. */
function diffBlock(text) {
    const longest = (text.match(/`+/g) || []).reduce((max, run) => Math.max(max, run.length), 2);
    const fence = '`'.repeat(longest + 1);

    return fence + 'diff\n' + text + '\n' + fence;
}

/**
 * @return Diff line of a finding. The last line of a finding shows its location. A line longer than `lineChars` is cut
 *      before the location, so that the location stays visible. A location longer than two thirds of the line keeps its end,
 *      with the file name and the line.
 */
function diffLine(sign, f, val, last, lineChars) {
    const note = { 'deprecated-removal': ` [${f.hint || 'deprecated'}]`, 'experimental': ' [experimental]' }[f.kind] || '';
    const text = sign + ' ' + f.key + (val ? ': ' + val : '');
    const where = last ? note + (f.location ? ' (' + f.location + ')' : '') : '';

    if (text.length + where.length <= lineChars)
        return text + where;

    const room = Math.floor(lineChars * 2 / 3);
    const tail = where.length <= room ? where : note + ' (...' + f.location.slice(-(room - note.length - 6)) + ')';

    return text.slice(0, lineChars - tail.length - 3) + '...' + tail;
}

/**
 * @return Diff block with its heading, or wrapped in `<details>` when `collapse` is set.
 */
function formatChanges(block, shown, collapse) {
    if (!collapse)
        return `Detected changes (\`-\` target branch, \`+\` this PR):\n\n${block}`;

    // Inside <details>, CommonMark keeps a raw HTML block open until a blank line: use <code> in <summary> instead of
    // backticks, and leave a blank line after </summary> so the diff fence is parsed as code rather than raw HTML.
    return `<details>\n<summary>Detected changes (${shown} shown; <code>-</code> target branch, <code>+</code> this PR)</summary>\n\n`
        + `${block}\n</details>`;
}

/**
 * @param options Most lines, characters in a line and UTF-8 bytes of the changes section, and whether to collapse the diff
 *      under `<details>`. Each limit is unlimited if not set.
 * @param runUrl Link to the run with the check summary, or undefined.
 * @return Detected changes section, with the number of changes that are not shown and the summary link.
 */
function renderFindings(res, { lines = Infinity, lineChars = Infinity, bytes = Infinity, collapse = false }, runUrl) {
    const diffBudget = bytes - Buffer.byteLength(formatChanges('', res.findings.length, collapse));
    const diff = [];
    let size = 0;
    let shown = 0;

    for (const f of res.findings) {
        const add = [];

        if (f.before !== null)
            add.push(diffLine('-', f, f.before, f.after === null, lineChars));

        if (f.after !== null)
            add.push(diffLine('+', f, f.after, true, lineChars));

        const addBytes = Buffer.byteLength(add.join('\n')) + 1;

        if (diff.length + add.length > lines || size + addBytes > diffBudget)
            break;

        diff.push(...add);
        size += addBytes;
        shown++;
    }

    const out = [formatChanges(diffBlock(diff.join('\n')), shown, collapse)];
    const notShown = res.findings.length + (res.moreFindings || 0) - shown;

    if (notShown > 0)
        out.push(`${notShown} more changes are not shown here.`);

    if (runUrl)
        out.push(`See the [check summary](${runUrl}).`);

    return out.join('\n\n');
}

/** @return Link to an RFC file. */
function rfcLink(rfc, links) {
    const [repo, ref] = rfc.source === 'pr' ? [links.headRepoUrl, links.headSha] : [links.baseRepoUrl, links.baseRef];
    const path = `${ref}/${rfc.path}`.split('/').map(encodeURIComponent).join('/').replaceAll('(', '%28').replaceAll(')', '%29');
    const label = rfc.path.replace(/[\\`*_[\]~<>&]/g, '\\$&').replace(/[\r\n]/g, ' ');

    return `[${label}](${repo}/blob/${path})`;
}

/** @return Title of an outcome. */
function title(res) {
    return {
        'clean': 'No public behavior changes',
        'review': 'Review deprecated or experimental changes',
        'check': 'Review the changes to the check',
        'rfc-found': 'Review the RFC',
        'rfc-name': 'Fix the RFC filename',
        'rfc-missing': 'RFC needed',
        'error': 'Check could not finish',
    }[res.outcome];
}

/** @return Explanation of a check that could not finish. */
function failure(step) {
    return {
        'tests': 'The tests of the check fail. Fix the check in this PR.',
        'java': 'The check could not set up Java. Rerun the check.',
        'base': 'The check could not build the target branch or describe its public declarations. Rerun the check. ' +
            'If it fails again, the check needs a fix on the target branch.',
        'merge': 'The check could not build the PR merged into the target branch or describe its public declarations. ' +
            'If the PR does not compile, fix it. If the check log points to `.github/public-behavior/describe`, the PR changes ' +
            `code that the check reads: [update the check](${CHANGING_URL}) in this PR. Otherwise rerun the check.`,
    }[step] || 'The check failed for a technical reason. Rerun the check.';
}

/**
 * @param res Result: validated in the comment, or with all findings in the job summary.
 * @param links Head repository URL, head SHA, base repository URL, base ref and, in the comment, the run URL.
 * @param options Formatting and size options of the report, see {@link renderFindings}.
 * @return Markdown report.
 */
function render(res, links, options = {}) {
    const out = [`### Public behavior changes: ${title(res)}`, ''];

    if (res.outcome === 'clean') {
        out.push('The check found no change to the public contract.');

        return out.join('\n');
    }

    if (res.outcome === 'error') {
        out.push(failure(res.step));

        if (links.runUrl)
            out.push('', `The [check log](${links.runUrl}) shows the cause.`);

        return out.join('\n');
    }

    if (res.outcome === 'review') {
        out.push(`This PR removes deprecated declarations or changes experimental API. The [RFC process](${PROCESS_URL}) lets ` +
            'authors remove APIs deprecated before it without an RFC, and experimental APIs may change in any release.',
            '',
            'Reviewer: decide whether these changes need an RFC. For a removed declaration, check when it was deprecated.');
    }
    else if (res.outcome === 'check') {
        out.push('This PR changes only the check. The target branch is described by its own version of the check and this PR by ' +
            'the new one, so the changes below are declarations that the new version describes differently.',
            '',
            'Reviewer: check that the check still describes everything that users rely on, and describes it correctly.');
    }
    else if (res.outcome === 'rfc-found') {
        out.push(`RFC: ${res.rfcs.map(r => rfcLink(r, links)).join(', ')}.`,
            '',
            'Reviewer: check that the RFC covers the changes below, review compatibility and verify any required vote on the dev list.');
    }
    else if (res.outcome === 'rfc-name') {
        out.push(...res.invalidNames.map(p => `- ${code(p)} does not match ${code(RFC_FORMAT)}.`),
            '',
            `Rename the file, for example to ${code(RFC_EXAMPLE)}.`);
    }
    else {
        out.push(`This PR changes the [public contract](${CONTRACT_URL}). ` +
            `The [RFC process](${PROCESS_URL}) requires an RFC for such changes, including compatible additions.`,
            '',
            `Add or update an RFC file in this PR, for example ${code(RFC_EXAMPLE)}. ` +
            'If the target branch already has an RFC for this change, add a link to that file in the PR description.');

        if (res.badLinks.length > 0) {
            out.push('', ...res.badLinks.map(l => `- ${code(l.path)} ` + {
                name: `does not match ${code(RFC_FORMAT)}.`,
                missing: 'is not on the target branch.',
            }[l.reason]));
        }
    }

    if (res.notShown)
        out.push('', `This comment shows only part of the RFC list (${res.notShown} more).`);

    out.push('');

    const bytes = (options.bytes ?? Infinity) - Buffer.byteLength(out.join('\n')) - 1;

    out.push(renderFindings(res, { ...options, bytes }, links.runUrl));

    return out.join('\n').trimEnd();
}

module.exports = { title, render };
