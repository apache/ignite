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

// Compares the declarations of the target branch and the PR merge. README.md describes the format of the declarations.

'use strict';

/** Parses the declarations printed by describe/describe.sh. Columns that an older version does not print are empty. */
function parse(text) {
    const res = new Map();

    for (const line of text.split('\n')) {
        if (!line)
            continue;

        const [area, key, value = '', flags = '', location = '', deprecation = ''] = line.split('\t');

        res.set(area + '\t' + key, { area, key, value, flags: flags.split(',').filter(Boolean), location, deprecation });
    }

    return res;
}

/**
 * @return Declarations added, removed or changed by the PR. A removed deprecated declaration and a change within
 *      experimental API have their own kinds: the reviewer decides whether they need an RFC. Transitioning an existing
 *      declaration between experimental and the stable contract needs an RFC; while an enclosing type is experimental, its
 *      members stay experimental too. Each finding keeps the declaration's own location; a removed deprecated declaration
 *      also carries the location of the annotation that deprecates it.
 */
function compare(baseText, mergeText) {
    const base = parse(baseText);
    const merge = parse(mergeText);
    const res = [];

    const finding = (b, m) => {
        const kind = !m && b.flags.includes('deprecated') ? 'deprecated-removal'
            : (!b || b.flags.includes('experimental')) && (!m || m.flags.includes('experimental')) ? 'experimental'
            : 'contract';

        res.push({
            area: (b || m).area,
            key: (b || m).key,
            before: b ? b.value : null,
            after: m ? m.value : null,
            kind,
            location: (m || b).location,
            ...(kind === 'deprecated-removal' && b.deprecation ? { deprecation: b.deprecation } : {}),
        });
    };

    for (const [id, b] of base) {
        const m = merge.get(id);

        if (!m || m.value !== b.value)
            finding(b, m);
    }

    for (const [id, m] of merge) {
        if (!base.has(id))
            finding(null, m);
    }

    return res.sort((a, b) => a.area.localeCompare(b.area) || a.key.localeCompare(b.key));
}

module.exports = { compare };
