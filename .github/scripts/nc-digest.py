#!/usr/bin/env python3
"""Write per-variable digests of NetCDF files as JSON, so that runs can be
compared bit-for-bit without moving the files themselves.

    nc-digest.py <out.json> <file.nc> [<file.nc> ...]

For every variable: dtype, shape and the SHA-256 of its raw data (no masking or
scaling). Two variables have the same digest exactly when their data are
bitwise identical; headers and attributes are not included, since they record
run settings (start time, restart flag) that differ between equivalent runs.
Compare digest files with compare-digests.py.
"""

import hashlib
import json
import os
import sys

import netCDF4
import numpy as np


def digest(path):
    out = {}
    with netCDF4.Dataset(path) as ds:
        ds.set_auto_maskandscale(False)
        for name, var in ds.variables.items():
            data = np.ascontiguousarray(var[...])
            out[name] = {
                'dtype': str(data.dtype),
                'shape': list(data.shape),
                'sha256': hashlib.sha256(data.tobytes()).hexdigest(),
            }
    return out


def main():
    if len(sys.argv) < 3:
        sys.exit('usage: nc-digest.py <out.json> <file.nc> [<file.nc> ...]')
    result = {}
    for path in sys.argv[2:]:
        result[os.path.basename(path)] = digest(path)
        print('{}: {} variables'.format(os.path.basename(path), len(result[os.path.basename(path)])))
    with open(sys.argv[1], 'w') as f:
        json.dump(result, f, indent=1, sort_keys=True)


if __name__ == '__main__':
    main()
