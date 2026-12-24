#!/usr/bin/env python3
"""Compare two digest files written by nc-digest.py.

    compare-digests.py <reference.json> <candidate.json> [<file name> ...]

With file names, compares those files (each must be in both digests); without,
compares every file the two digests have in common. Prints one tab-separated
line per file, "<file>\tOK\t<detail>" or "<file>\tFAIL\t<detail>", and exits 1
if any file differs or is missing, 0 otherwise.
"""

import json
import sys


def compare(ref, test):
    """Return a list of differences between two {variable: digest} maps."""
    diffs = []
    only_ref, only_test = sorted(set(ref) - set(test)), sorted(set(test) - set(ref))
    if only_ref:
        diffs.append('only in reference: ' + ', '.join(only_ref))
    if only_test:
        diffs.append('only in candidate: ' + ', '.join(only_test))
    for name in sorted(set(ref) & set(test)):
        a, b = ref[name], test[name]
        if a['shape'] != b['shape'] or a['dtype'] != b['dtype']:
            diffs.append('{} ({} {} vs {} {})'.format(name, a['dtype'], a['shape'], b['dtype'], b['shape']))
        elif a['sha256'] != b['sha256']:
            diffs.append(name)
    return diffs


def main():
    if len(sys.argv) < 3:
        sys.exit('usage: compare-digests.py <reference.json> <candidate.json> [<file name> ...]')
    with open(sys.argv[1]) as f:
        ref = json.load(f)
    with open(sys.argv[2]) as f:
        test = json.load(f)
    files = sys.argv[3:] or sorted(set(ref) & set(test))
    if not files:
        print('-\tFAIL\tno files in common')
        return 1
    failed = False
    for name in files:
        if name not in ref or name not in test:
            where = 'reference' if name not in ref else 'candidate'
            print('{}\tFAIL\tmissing from {}'.format(name, where))
            failed = True
            continue
        diffs = compare(ref[name], test[name])
        if diffs:
            shown = '; '.join(diffs[:20]) + (' ... and {} more'.format(len(diffs) - 20) if len(diffs) > 20 else '')
            print('{}\tFAIL\t{} of {} variables differ: {}'.format(name, len(diffs), len(ref[name]), shown))
            failed = True
        else:
            print('{}\tOK\tall {} variables bitwise-identical'.format(name, len(ref[name])))
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
