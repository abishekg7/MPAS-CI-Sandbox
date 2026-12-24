#!/usr/bin/env python3
"""Work out the run times for the _test-runs.yml restart test from a test case's
namelist.atmosphere, and print them as JSON.

    run-test-times.py <namelist.atmosphere>

The restart point is the latest time at or before half the run that is a whole
number of time steps and of every physics interval that is set (radiation,
convection, PBL). MPAS restarts its physics alarms at the restart time, so a
restart between two radiation calls would call radiation early and could not
be bit-for-bit with the uninterrupted run.

Output keys:
  start, mid, end           timestamps YYYY-MM-DD_hh:mm:ss
  full, first, second       durations D_HH:MM:SS (whole run; start->mid; mid->end)
  dt, steps, mid_steps      time step (s), steps in the run, steps before mid
  align                     seconds the restart point is a multiple of
"""

import datetime
import json
import math
import re
import sys


def read_namelist(path):
    opts = {}
    with open(path) as f:
        for line in f:
            m = re.match(r"\s*(config_\w+)\s*=\s*(.+?)\s*$", line)
            if m:
                opts[m.group(1).lower()] = m.group(2).strip().strip("'\"")
    return opts


def seconds(s):
    """MPAS time interval ([D_][HH:]MM:SS, or plain seconds) -> int seconds."""
    m = re.fullmatch(r"(?:(\d+)_)?(?:(\d+):)?(?:(\d+):)?(\d+(?:\.\d+)?)", s)
    if not m:
        raise ValueError("cannot parse interval '{}'".format(s))
    d, a, b, sec = m.groups()
    h, mi = (int(a), int(b)) if b is not None else (0, int(a) if a else 0)
    total = int(d or 0) * 86400 + h * 3600 + mi * 60 + float(sec)
    if total != int(total):
        raise ValueError("interval '{}' is not a whole number of seconds".format(s))
    return int(total)


def interval(sec):
    d, r = divmod(sec, 86400)
    h, r = divmod(r, 3600)
    m, s = divmod(r, 60)
    return "{}_{:02d}:{:02d}:{:02d}".format(d, h, m, s)


def main():
    if len(sys.argv) != 2:
        sys.exit("usage: run-test-times.py <namelist.atmosphere>")
    nml = read_namelist(sys.argv[1])
    for key in ("config_start_time", "config_run_duration", "config_dt"):
        if key not in nml:
            sys.exit("error: {} not in {}".format(key, sys.argv[1]))

    dt = float(nml["config_dt"])
    if dt != int(dt):
        sys.exit("error: config_dt = {} is not a whole number of seconds".format(dt))
    dt = int(dt)
    full = seconds(nml["config_run_duration"])
    if full % dt:
        sys.exit("error: run duration {} s is not a whole number of {} s steps".format(full, dt))

    align = dt
    for key in ("config_radtlw_interval", "config_radtsw_interval",
                "config_conv_interval", "config_pbl_interval"):
        v = nml.get(key, "none")
        if v and v.lower() != "none":
            align = align * seconds(v) // math.gcd(align, seconds(v))

    mid = (full // 2) // align * align
    if mid == 0:
        sys.exit("error: no restart point before half the run ({} s) that is a multiple "
                 "of the time step and physics intervals ({} s)".format(full // 2, align))

    start = datetime.datetime.strptime(nml["config_start_time"], "%Y-%m-%d_%H:%M:%S")
    fmt = "%Y-%m-%d_%H:%M:%S"
    print(json.dumps({
        "start": start.strftime(fmt),
        "mid": (start + datetime.timedelta(seconds=mid)).strftime(fmt),
        "end": (start + datetime.timedelta(seconds=full)).strftime(fmt),
        "full": interval(full),
        "first": interval(mid),
        "second": interval(full - mid),
        "dt": dt,
        "steps": full // dt,
        "mid_steps": mid // dt,
        "align": align,
    }))


if __name__ == "__main__":
    main()
