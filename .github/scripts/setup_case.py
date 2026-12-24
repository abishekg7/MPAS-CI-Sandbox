#!/usr/bin/env python3
"""
Set up an MPAS-Atmosphere run directory for one of the pre-generated test
cases in /glade/work/agopal/mpas_cases, and write a PBS job script into it.

Run it from the root of an MPAS-Model source tree in which the atmosphere
core has been built:

    cd /path/to/MPAS-Model
    /glade/work/agopal/mpas_cases/setup_case.py <run_dir> <case> [options]

Steps:
  1. testing_and_setup/atmosphere/setup_run_dir.py -a <run_dir>
     (links atmosphere_model, build_tables and physics tables; copies the
      default namelist/streams/stream_list files)
  2. stages the case's .nc inputs (init, surface-update, LBC files) in
     /glade/derecho/scratch/agopal/mpas_cases/<case dir>, recopying any that
     are missing or older than the copy in /glade/work, and symlinks the
     staged files; copies the graph partition file (running gpmetis if the
     partition doesn't exist yet)
  3. edits namelist.atmosphere and streams.atmosphere for the case
  4. writes run.pbs

Use --list to see the cases. Nothing is submitted; run `qsub run.pbs`.

CI copy (.github/scripts/setup_case.py, from /glade/work/agopal/mpas_cases):
the defaults above still apply on Derecho, and these options make it usable on
a CI runner, where the case inputs come from a test-data archive:

    --cases-root DIR    where <case dir>/ holds the inputs (env MPAS_CASES_ROOT)
    --grids-root DIR    graph.info directories (env MPAS_GRIDS_ROOT)
    --stage-root none   link inputs straight from --cases-root (env MPAS_STAGING_ROOT)
    --no-job            do not write run.pbs
    --set G:OPT=VAL     extra namelist setting in &G (repeatable)
    --stream S:ATTR=VAL extra attribute on stream S in streams.atmosphere (repeatable)
    --ci-info CASE      print {"case", "dir", "data"} as JSON and exit; "data" is the
                        CI test-data archive (RELEASE_TESTDATA_<DATA> in ci-config.env)
    --pack CASE         write <data>.tar.gz with the case inputs, for a CI release asset

With 1 MPI task no partition file is needed, so none is copied.
"""

import argparse
import glob
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tarfile

# Derecho defaults; each can be overridden by an option or environment variable.
CASES_ROOT = os.environ.get('MPAS_CASES_ROOT', '/glade/work/agopal/mpas_cases')
GRIDS = os.environ.get('MPAS_GRIDS_ROOT', '/glade/work/agopal/grids')
# Scratch staging area for the .nc inputs, mirroring CASES_ROOT's layout
# ('none' links the inputs straight from CASES_ROOT)
STAGING_ROOT = os.environ.get('MPAS_STAGING_ROOT', '/glade/derecho/scratch/agopal/mpas_cases')
GPMETIS = os.environ.get('GPMETIS', '/glade/campaign/mmm/wmr/mpas_tutorial/metis/bin/gpmetis')
CORES_PER_NODE = 128
GPUS_PER_NODE = 4

# Physics-free settings shared by the idealized cases (from the official
# MPAS test-case namelists).
IDEAL_PHYS = {
    'physics': {
        'config_physics_suite': "'none'",
        'config_o3climatology': 'false',
        'config_radtlw_interval': "'00:30:00'",
        'config_radtsw_interval': "'00:30:00'",
    },
}

# Settings from the official supercell test case; also used for squall_line,
# which runs on the same grid.
SUPERCELL_NML = {
    'nhyd_model': {
        'config_dt': '3.0',
        'config_split_dynamics_transport': 'false',
        'config_number_of_sub_steps': '6',
        'config_dynamics_split_steps': '1',
        'config_h_mom_eddy_visc2': '500.0',
        'config_h_mom_eddy_visc4': '0.0',
        'config_v_mom_eddy_visc2': '500.0',
        'config_h_theta_eddy_visc2': '500.0',
        'config_h_theta_eddy_visc4': '0.0',
        'config_v_theta_eddy_visc2': '500.0',
        'config_horiz_mixing': "'2d_fixed'",
        'config_len_disp': '538.86',
        'config_theta_adv_order': '3',
        'config_w_adv_order': '3',
        'config_u_vadv_order': '3',
        'config_w_vadv_order': '3',
        'config_theta_vadv_order': '3',
        'config_coef_3rd_order': '0.25',
        'config_epssm': '0.1',
        'config_smdiv': '0.1',
        'config_mix_full': 'false',
        'config_monotonic': 'true',
        'config_h_ScaleWithMesh': 'false',
    },
    'damping': {'config_zd': '20000.0', 'config_xnutr': '0.0'},
    'physics': dict(IDEAL_PHYS['physics'], config_microp_scheme="'mp_kessler'"),
}

# Each case gives:
#   dir      directory under CASES_ROOT holding the init file (and partitions)
#   init     init file name
#   prefix   graph partition prefix (without '.part.')
#   graph    directory under GRIDS with <prefix>.part.* files and <prefix> (for gpmetis)
#   data     CI test-data archive name (optional; default: the case name)
#   ntasks   default MPI tasks (CPU)
#   start    config_start_time
#   duration default config_run_duration
#   history  default output stream interval
#   restart  default restart output interval (optional; none if absent)
#   sfc      surface-update file, or None
#   lbc      LBC input interval for limited-area runs, or None
#   nml      namelist overrides {group: {option: value}}
CASES = {
    'global_30km': dict(
        desc='Global 30-km quasi-uniform mesh (x1.655362), ERA5 2014-09-10, 55 levels',
        dir='global_30km', init='x1.655362.init.nc', prefix='x1.655362.graph.info',
        graph='30km', ntasks=128, start='2014-09-10_00:00:00',
        duration='00:30:00', history='none', restart='00:30:00',
        sfc='x1.655362.sfc_update.nc', lbc=None,
        nml={'nhyd_model': {'config_dt': '180.0', 'config_len_disp': '30000.0'},
             'physics': {'config_radtlw_interval': "'00:30:00'",
                         'config_radtsw_interval': "'00:30:00'"}}),
    'global_120km': dict(
        desc='Global 120-km quasi-uniform mesh (x1.40962), ERA5 2014-09-10, 55 levels',
        dir='global_120km', init='x1.40962.init.nc', prefix='x1.40962.graph.info',
        graph='120km', ntasks=128, start='2014-09-10_00:00:00',
        duration='1_00:00:00', history='6:00:00', sfc='x1.40962.sfc_update.nc', lbc=None,
        nml={'nhyd_model': {'config_dt': '720.0', 'config_len_disp': '120000.0'}},
        data='120km'),
    'varres': dict(
        desc='Global 60-15 km variable-resolution mesh (x4.535554), ERA5 2014-09-10, 55 levels',
        dir='varres_x4.535554', init='x4.535554.init.nc', prefix='x4.535554.graph.info',
        graph='x4.535554', ntasks=128, start='2014-09-10_00:00:00',
        duration='06:00:00', history='6:00:00', sfc='x4.535554.sfc_update.nc', lbc=None,
        nml={'nhyd_model': {'config_dt': '90.0', 'config_len_disp': '15000.0'},
             'physics': {'config_radtlw_interval': "'00:15:00'",
                         'config_radtsw_interval': "'00:15:00'"}}),
    'lam': dict(
        desc='Limited-area CONUS mesh (~100-120 km, 2688 cells), CFSv2 2019-09-01..04, 6-h LBCs',
        dir='regional_conus', init='CONUS.init.nc', prefix='CONUS.graph.info',
        graph='conus', ntasks=16, start='2019-09-01_00:00:00',
        duration='1_00:00:00', history='6:00:00', sfc=None, lbc='6:00:00',
        nml={'nhyd_model': {'config_dt': '600.0', 'config_len_disp': '100000.0'},
             'limited_area': {'config_apply_lbcs': 'true'}}),
    'jw': dict(
        desc='Jablonowski-Williamson baroclinic wave, x1.40962, 26 levels (jw_case2 = '
             'perturbed; use --jw-variant for 1 or 3)',
        dir='idealized/jw_case2', init='jw_case2.init.nc', prefix='x1.40962.graph.info',
        graph='120km', ntasks=128, start='0000-01-01_00:00:00',
        duration='16_00:00:00', history='24:00:00', sfc=None, lbc=None,
        nml={'nhyd_model': {
                'config_dt': '450.0',
                'config_split_dynamics_transport': 'false',
                'config_number_of_sub_steps': '6',
                'config_dynamics_split_steps': '1',
                'config_h_mom_eddy_visc2': '0.0',
                'config_h_mom_eddy_visc4': '0.0',
                'config_v_mom_eddy_visc2': '0.0',
                'config_h_theta_eddy_visc2': '0.0',
                'config_h_theta_eddy_visc4': '0.0',
                'config_v_theta_eddy_visc2': '0.0',
                'config_horiz_mixing': "'2d_smagorinsky'",
                'config_len_disp': '120000.',
                'config_u_vadv_order': '3',
                'config_w_vadv_order': '3',
                'config_theta_vadv_order': '3',
                'config_scalar_vadv_order': '3',
                'config_theta_adv_order': '3',
                'config_scalar_adv_order': '3',
                'config_scalar_advection': 'false',
                'config_positive_definite': 'false',
                'config_coef_3rd_order': '1.0',
                'config_monotonic': 'false',
                'config_epssm': '0.1',
                'config_smdiv': '0.1'},
             'damping': {'config_zd': '22000.0', 'config_xnutr': '0.0'},
             **IDEAL_PHYS}),
    'supercell': dict(
        desc='Supercell (Weisman-Klemp), 3-D doubly periodic 500-m grid, 40 levels, Kessler microphysics',
        dir='idealized/supercell', init='supercell.init.nc', prefix='supercell.graph.info',
        graph='idealized/supercell', ntasks=32, start='0000-01-01_00:00:00',
        duration='02:00:00', history='00:30:00', sfc=None, lbc=None, nml=SUPERCELL_NML),
    'squall_line': dict(
        desc='Squall line on the supercell grid, 40 levels, Kessler microphysics '
             '(dynamics settings copied from the supercell case)',
        dir='idealized/squall_line', init='squall_line.init.nc', prefix='supercell.graph.info',
        graph='idealized/supercell', ntasks=32, start='0000-01-01_00:00:00',
        duration='03:00:00', history='00:30:00', sfc=None, lbc=None, nml=SUPERCELL_NML),
    'mountain_wave': dict(
        desc='2-D Schaer mountain wave, 70 levels',
        dir='idealized/mountain_wave', init='mountain_wave.init.nc', prefix='mtn_wave.graph.info',
        graph='idealized/mtn_wave', ntasks=8, start='0000-01-01_00:00:00',
        duration='05:00:00', history='00:30:00', sfc=None, lbc=None,
        nml={'nhyd_model': {
                'config_dt': '6.0',
                'config_split_dynamics_transport': 'false',
                'config_number_of_sub_steps': '6',
                'config_dynamics_split_steps': '1',
                'config_h_mom_eddy_visc2': '10.0',
                'config_h_mom_eddy_visc4': '0.0',
                'config_v_mom_eddy_visc2': '10.0',
                'config_h_theta_eddy_visc2': '10.0',
                'config_h_theta_eddy_visc4': '0.0',
                'config_v_theta_eddy_visc2': '10.0',
                'config_horiz_mixing': "'2d_fixed'",
                'config_len_disp': '577.35',
                'config_theta_adv_order': '3',
                'config_w_adv_order': '3',
                'config_u_vadv_order': '3',
                'config_w_vadv_order': '3',
                'config_theta_vadv_order': '3',
                'config_coef_3rd_order': '0.25',
                'config_scalar_advection': 'false',
                'config_epssm': '0.1',
                'config_smdiv': '0.1',
                'config_h_ScaleWithMesh': 'false'},
             'damping': {'config_zd': '10500.0', 'config_xnutr': '0.1'},
             **IDEAL_PHYS}),
    'les': dict(
        desc='LES (init case 10), 48-m doubly periodic grid, 100 levels, 3-km top, '
             'prognostic 1.5-order TKE',
        dir='idealized/les_case10', init='les_case10.init.nc', prefix='48m_28080.graph.info',
        graph='idealized/les_48m', ntasks=128, start='0000-01-01_05:00:00',
        duration='00:10:00', history='01:00:00', sfc=None, lbc=None,
        nml={'nhyd_model': {
                'config_dt': '1.0',
                'config_split_dynamics_transport': 'false',
                'config_number_of_sub_steps': '16',
                'config_dynamics_split_steps': '1',
                'config_h_mom_eddy_visc2': '0.0',
                'config_h_mom_eddy_visc4': '0.0',
                'config_v_mom_eddy_visc2': '0.0',
                'config_h_theta_eddy_visc2': '0.0',
                'config_h_theta_eddy_visc4': '0.0',
                'config_v_theta_eddy_visc2': '0.0',
                'config_horiz_mixing': "'2d_smagorinsky'",
                'config_les_model': "'prognostic_1.5_order'",
                'config_les_surface': "'specified'",
                'config_surface_heat_flux': '0.03',
                'config_surface_moisture_flux': '0.0',
                'config_surface_drag_coefficient': '0.006',
                'config_len_disp': '48.0',
                'config_visc4_2dsmag': '0.005',
                'config_del4u_div_factor': '1.0',
                'config_theta_adv_order': '4',
                'config_w_adv_order': '4',
                'config_u_vadv_order': '4',
                'config_w_vadv_order': '4',
                'config_theta_vadv_order': '4',
                'config_coef_3rd_order': '0.0',
                'config_smdiv': '0.1',
                'config_mix_full': 'true',
                'config_mix_scalars': 'true',
                'config_apvm_upwinding': '0.0',
                'config_scalar_advection': 'true',
                'config_monotonic': 'true',
                'config_h_ScaleWithMesh': 'false'},
             'damping': {'config_zd': '20000.0', 'config_xnutr': '0.0'},
             'physics': dict(IDEAL_PHYS['physics'], config_microp_scheme="'mp_wsm6'")}),
}

# JW baroclinic wave on the 30-km mesh: the 120-km 'jw' case with dt and
# config_len_disp scaled by 1/4. Only the perturbed init (case 2) is archived,
# so --jw-variant does not apply.
CASES['jw_30km'] = dict(
    CASES['jw'],
    desc='Jablonowski-Williamson baroclinic wave (perturbed, init case 2), x1.655362, 26 levels',
    dir='idealized/jw_case2_30km', init='jw_case2_30km.init.nc', prefix='x1.655362.graph.info',
    graph='30km',
    nml=dict(CASES['jw']['nml'],
             nhyd_model=dict(CASES['jw']['nml']['nhyd_model'],
                             config_dt='112.5', config_len_disp='30000.')))

# JW baroclinic wave on the 240-km mesh: the 120-km 'jw' case with dt and
# config_len_disp doubled. Only the perturbed init (case 2) is archived.
CASES['jw_240km'] = dict(
    CASES['jw'],
    desc='Jablonowski-Williamson baroclinic wave (perturbed, init case 2), x1.10242, 26 levels',
    dir='idealized/jw_case2_240km', init='jw_case2_240km.init.nc', prefix='x1.10242.graph.info',
    graph='240km',
    nml=dict(CASES['jw']['nml'],
             nhyd_model=dict(CASES['jw']['nml']['nhyd_model'],
                             config_dt='900.0', config_len_disp='240000.')))

# Global 240-km real-data case: same init_atmosphere configuration as
# global_30km/global_120km (ERA5 2014-09-10, 55 levels, daily SST updates).
CASES['global_240km'] = dict(
    CASES['global_120km'],
    desc='Global 240-km quasi-uniform mesh (x1.10242), ERA5 2014-09-10, 55 levels',
    dir='global_240km', init='x1.10242.init.nc', prefix='x1.10242.graph.info',
    graph='240km', sfc='x1.10242.sfc_update.nc', data='240km',
    nml={'nhyd_model': {'config_dt': '1200.0', 'config_len_disp': '240000.0'}})

ALIASES = {
    '30km': 'global_30km', 'global30': 'global_30km', 'x1.655362': 'global_30km',
    '120km': 'global_120km', 'global120': 'global_120km', 'x1.40962': 'global_120km',
    'x4.535554': 'varres', 'varres_x4.535554': 'varres',
    'regional': 'lam', 'regional_conus': 'lam', 'conus': 'lam',
    'jw_baroclinic_wave': 'jw', 'baroclinic_wave': 'jw',
    'jw30': 'jw_30km', 'jw_case2_30km': 'jw_30km',
    'jw240': 'jw_240km', 'jw_case2_240km': 'jw_240km',
    '240km': 'global_240km', 'global240': 'global_240km', 'x1.10242': 'global_240km',
    'squall': 'squall_line', 'mtn_wave': 'mountain_wave', 'les_case10': 'les',
}


def die(msg):
    sys.exit('setup_case: error: ' + msg)


def set_nml(text, group, option, value):
    """Set option = value in &group, replacing an existing line or adding one."""
    m = re.search(r'^&' + re.escape(group) + r'\b.*?^/', text, flags=re.M | re.S | re.I)
    if not m:
        return text.rstrip('\n') + '\n&{}\n    {} = {}\n/\n'.format(group, option, value)
    block = m.group(0)
    line_re = re.compile(r'^(\s*)' + re.escape(option) + r'\s*=.*$', flags=re.M | re.I)
    if line_re.search(block):
        new = line_re.sub(lambda l: '{}{} = {}'.format(l.group(1), option, value), block, count=1)
    else:
        new = block[:-1] + '    {} = {}\n/'.format(option, value)
    return text[:m.start()] + new + text[m.end():]


def set_stream(text, stream, attr, value):
    """Set attr="value" on the <stream>/<immutable_stream> named stream."""
    m = re.search(r'<(immutable_stream|stream)\s+name="' + re.escape(stream) + r'"[^>]*>', text)
    if not m:
        die('stream "{}" not found in streams.atmosphere'.format(stream))
    tag = m.group(0)
    attr_re = re.compile(r'(\s' + re.escape(attr) + r'=")[^"]*(")')
    if attr_re.search(tag):
        new = attr_re.sub(lambda a: a.group(1) + value + a.group(2), tag, count=1)
    else:
        new = re.sub(r'\s*(/?>)$', '\n        {}="{}" \\1'.format(attr, value), tag)
    return text[:m.start()] + new + text[m.end():]


def link(src, dst_dir):
    dst = os.path.join(dst_dir, os.path.basename(src))
    if os.path.lexists(dst):
        if os.path.islink(dst) and os.path.realpath(dst) == os.path.realpath(src):
            return
        os.remove(dst)
    os.symlink(src, dst)
    print('Linking ' + os.path.basename(src))


def stage(src, case):
    """Make sure an up-to-date copy of the .nc file src is in the scratch
    staging area (STAGING_ROOT/<case dir>/) and return its path.

    The staged copy is current if it has the same size as src and is not
    older than src. Otherwise src is copied again. Copies get a fresh mtime,
    so scratch purges don't see them as old files.
    With STAGING_ROOT 'none', src itself is returned (no copy).
    """
    if STAGING_ROOT == 'none':
        return src
    stage_dir = os.path.join(STAGING_ROOT, case['dir'])
    dst = os.path.join(stage_dir, os.path.basename(src))
    s = os.stat(src)
    if os.path.isfile(dst):
        d = os.stat(dst)
        if d.st_size == s.st_size and d.st_mtime >= s.st_mtime:
            print('Staged copy of {} is current'.format(os.path.basename(src)))
            return dst
        why = 'out of date'
    else:
        why = 'not staged yet'
    os.makedirs(stage_dir, exist_ok=True)
    print('Staging {} ({}, {:.0f} MB)'.format(os.path.basename(src), why, s.st_size / 1e6))
    tmp = dst + '.tmp'
    shutil.copyfile(src, tmp)
    os.replace(tmp, dst)
    return dst


def stage_and_link(src, case, run_dir):
    link(stage(src, case), run_dir)


def copy_file(src, dst_dir):
    dst = os.path.join(dst_dir, os.path.basename(src))
    if os.path.lexists(dst):
        os.remove(dst)
    shutil.copyfile(src, dst)
    print('Copying ' + os.path.basename(src))


def find_graph(case):
    """Return the path of the case's graph.info file (input to gpmetis), or
    None: looked for in the grids directory, then the case directory."""
    for d in (os.path.join(GRIDS, case['graph']), os.path.join(CASES_ROOT, case['dir'])):
        f = os.path.join(d, case['prefix'])
        if os.path.isfile(f):
            return f
    return None


def setup_partition(case, run_dir, nparts):
    """Copy the partition file for nparts into run_dir, looking in the
    staging area, the case's work directory and the grids directory, in that
    order. If none has it, generate it there with gpmetis. A 1-task run reads
    no partition file, so nothing is done for nparts == 1."""
    if nparts == 1:
        print('1 MPI task: no partition file needed')
        return
    part = '{}.part.{}'.format(case['prefix'], nparts)
    dirs = [os.path.join(CASES_ROOT, case['dir']), os.path.join(GRIDS, case['graph'])]
    if STAGING_ROOT != 'none':
        dirs.insert(0, os.path.join(STAGING_ROOT, case['dir']))
    for d in dirs:
        f = os.path.join(d, part)
        if os.path.isfile(f):
            copy_file(f, run_dir)
            return
    graph = find_graph(case)
    if not graph:
        die('no {} in {} and no {} to partition'.format(part, ', '.join(dirs), case['prefix']))
    gpmetis = GPMETIS if os.access(GPMETIS, os.X_OK) else shutil.which('gpmetis')
    if not gpmetis:
        die('{} missing and gpmetis not found (looked at {} and in PATH)'.format(part, GPMETIS))
    copy_file(graph, run_dir)
    print('Running gpmetis for {} partitions'.format(nparts))
    subprocess.run([gpmetis, '-minconn', '-contig', '-niter=200',
                    os.path.basename(graph), str(nparts)],
                   cwd=run_dir, check=True, stdout=subprocess.DEVNULL)
    os.remove(os.path.join(run_dir, os.path.basename(graph)))


def resolve_case(name, jw_variant='2'):
    """Return (key, case dict) for a case name or alias."""
    key = ALIASES.get(name, name)
    if key not in CASES:
        die('unknown case "{}"; use --list'.format(name))
    case = dict(CASES[key])
    case.setdefault('data', key)
    if key == 'jw':
        case['dir'] = 'idealized/jw_case' + jw_variant
        case['init'] = 'jw_case{}.init.nc'.format(jw_variant)
        if jw_variant != '2':
            case['data'] = 'jw_case' + jw_variant
    return key, case


def case_inputs(case):
    """The .nc input files of a case (init, surface update, LBCs)."""
    case_dir = os.path.join(CASES_ROOT, case['dir'])
    files = [os.path.join(case_dir, case['init'])]
    if not os.path.isfile(files[0]):
        die('init file {} not found'.format(files[0]))
    if case['sfc'] and os.path.isfile(os.path.join(case_dir, case['sfc'])):
        files.append(os.path.join(case_dir, case['sfc']))
    if case['lbc']:
        lbcs = sorted(glob.glob(os.path.join(case_dir, 'lbc.*.nc')))
        if not lbcs:
            die('no lbc.*.nc files in ' + case_dir)
        files += lbcs
    return files


# CI archives that other workflows also use (they carry namelists, streams and
# physics tables too): never overwrite them with a --pack archive.
SHARED_CI_ARCHIVES = ('240km', '120km')


def pack(key, case, ntasks_list, out_dir):
    """Write <out_dir>/<data>.tar.gz: top directory <data>/ holding the case's
    .nc inputs, its graph.info (if found) and partition files for ntasks_list."""
    if case['data'] in SHARED_CI_ARCHIVES:
        die('case {} uses the shared CI archive {}.tar.gz (RELEASE_TESTDATA_{}); '
            'nothing to pack'.format(key, case['data'], case['data'].upper()))
    work = os.path.join(os.path.abspath(out_dir), case['data'])
    if os.path.lexists(work):
        die('{} exists; remove it first'.format(work))
    os.makedirs(work)
    for f in case_inputs(case):
        copy_file(f, work)
    graph = find_graph(case)
    if graph:
        copy_file(graph, work)
    for n in ntasks_list:
        setup_partition(case, work, n)
    archive = work + '.tar.gz'
    print('Writing ' + archive)
    with tarfile.open(archive, 'w:gz') as tar:
        tar.add(work, arcname=case['data'])
    shutil.rmtree(work)
    size = os.path.getsize(archive) / 1e6
    tag = 'testdata-{}-v1'.format(case['data'])
    var = 'RELEASE_TESTDATA_' + case['data'].upper().replace('-', '_')
    print('\nDone: {} ({:.0f} MB). To use it in CI:'.format(archive, size))
    print('  gh release create {} {} --repo NCAR/MPAS-Model-CI'.format(tag, archive))
    print('  and add {}={} to .github/ci-config.env'.format(var, tag))


def write_job(run_dir, name, args, ntasks):
    if args.gpu:
        ppn = min(ntasks, GPUS_PER_NODE)
        nodes = math.ceil(ntasks / ppn)
        select = '{}:ncpus=64:mpiprocs={}:ngpus={}:mem=480gb'.format(nodes, ppn, ppn)
        launch = 'mpiexec -n {} -ppn {} set_gpu_rank ./atmosphere_model'.format(ntasks, ppn)
        env = ('export MPICH_GPU_SUPPORT_ENABLED=1   # needed only with config_gpu_aware_mpi\n'
               '#export NV_ACC_TIME=1\n')
    else:
        ppn = min(ntasks, args.ppn)
        nodes = math.ceil(ntasks / ppn)
        select = '{}:ncpus={}:mpiprocs={}:mem=235gb'.format(nodes, CORES_PER_NODE, ppn)
        launch = 'mpiexec -n {} -ppn {} ./atmosphere_model'.format(ntasks, ppn)
        env = ''
    modules = '' if args.modules == 'none' else 'module restore {}\n'.format(args.modules)
    priority = '#PBS -l job_priority={}\n'.format(args.priority) if args.priority else ''
    job = """#!/bin/bash
#PBS -A {acct}
#PBS -N {name}
#PBS -q {queue}
#PBS -l walltime={wall}
{priority}#PBS -l select={select}
#PBS -j oe
#PBS -o {rd}/run.pbs.out

cd {rd}
{modules}{env}
{launch}
status=$?
if grep -q 'CRITICAL ERROR' log.atmosphere.0000.out 2>/dev/null; then
    status=1
fi
exit $status
""".format(acct=args.account, name=name[:15], queue=args.queue, wall=args.walltime,
           priority=priority, select=select, rd=run_dir, modules=modules, env=env,
           launch=launch)
    path = os.path.join(run_dir, 'run.pbs')
    with open(path, 'w') as f:
        f.write(job)
    os.chmod(path, 0o755)
    print('Writing run.pbs')


def main():
    global CASES_ROOT, GRIDS, STAGING_ROOT
    p = argparse.ArgumentParser(
        description='Set up an MPAS-Atmosphere run directory for a test case. '
                    'Run from the root of a built MPAS-Model tree.')
    p.add_argument('run_dir', nargs='?', help='run directory to create')
    p.add_argument('case', nargs='?', help='test case (see --list)')
    p.add_argument('--list', action='store_true', help='list the cases and exit')
    p.add_argument('-n', '--ntasks', type=int,
                   help='MPI tasks (default: per case on CPU, 4 with --gpu)')
    p.add_argument('-d', '--duration', help='config_run_duration (default: per case)')
    p.add_argument('--history', help='output (history) stream interval, or none')
    p.add_argument('--restart', help='restart output interval, or none (default: per case, '
                   'otherwise none)')
    p.add_argument('--jw-variant', choices=['1', '2', '3'], default='2',
                   help='JW init case: 1 unperturbed, 2 perturbed, 3 normal-mode (default 2)')
    p.add_argument('-g', '--gpu', action='store_true',
                   help='GPU job: 4 ranks per node with set_gpu_rank')
    p.add_argument('--ppn', type=int, default=CORES_PER_NODE,
                   help='MPI ranks per node for CPU jobs (default 128)')
    p.add_argument('-A', '--account', default='NMMM0013')
    p.add_argument('-q', '--queue', default='develop')
    p.add_argument('-w', '--walltime', default='01:00:00')
    p.add_argument('--priority', default='premium', help="job_priority ('' to omit)")
    p.add_argument('-m', '--modules', default='mpas_gnu',
                   help="module collection to restore in the job, or 'none' (default mpas_gnu)")
    p.add_argument('-o', '--overwrite', action='store_true',
                   help='pass --overwrite to setup_run_dir.py')
    ci = p.add_argument_group('CI / portability options')
    ci.add_argument('--cases-root', default=CASES_ROOT,
                    help='directory holding the case directories (default %(default)s)')
    ci.add_argument('--grids-root', default=GRIDS,
                    help='directory holding the graph.info directories (default %(default)s)')
    ci.add_argument('--stage-root', default=STAGING_ROOT,
                    help="scratch staging area for the .nc inputs, or 'none' to link them "
                         "from --cases-root (default %(default)s)")
    ci.add_argument('--no-job', action='store_true', help='do not write run.pbs')
    ci.add_argument('--set', action='append', default=[], metavar='GROUP:OPTION=VALUE',
                    help="extra namelist setting, applied last, e.g. nhyd_model:config_dt=600.0 "
                         "(quote strings: physics:config_physics_suite=\"'none'\"); repeatable")
    ci.add_argument('--stream', action='append', default=[], metavar='STREAM:ATTR=VALUE',
                    help='extra streams.atmosphere attribute, applied last, e.g. '
                         'output:output_interval=1:00:00; repeatable')
    ci.add_argument('--ci-info', metavar='CASE',
                    help='print the case name, directory and CI data archive as JSON and exit')
    ci.add_argument('--pack', metavar='CASE',
                    help='write <data>.tar.gz with the inputs of CASE for a CI release asset, '
                         'then exit')
    ci.add_argument('--pack-ntasks', default='4',
                    help='comma list of MPI task counts to include partition files for '
                         'with --pack (default %(default)s)')
    ci.add_argument('--pack-dir', default='.', help='where --pack writes (default .)')
    args = p.parse_args()

    CASES_ROOT, GRIDS = os.path.abspath(args.cases_root), os.path.abspath(args.grids_root)
    STAGING_ROOT = args.stage_root if args.stage_root == 'none' else os.path.abspath(args.stage_root)

    nml_extra = []
    for item in args.set:
        m = re.match(r'^([A-Za-z_][A-Za-z0-9_]*):([A-Za-z_][A-Za-z0-9_]*)=(.+)$', item)
        if not m:
            die('--set {}: expected GROUP:OPTION=VALUE'.format(item))
        nml_extra.append(m.groups())
    stream_extra = []
    for item in args.stream:
        m = re.match(r'^([A-Za-z_][A-Za-z0-9_]*):([A-Za-z_][A-Za-z0-9_]*)=([^"<>]*)$', item)
        if not m:
            die('--stream {}: expected STREAM:ATTR=VALUE (no quotes or <>)'.format(item))
        stream_extra.append(m.groups())

    if args.ci_info:
        key, case = resolve_case(args.ci_info, args.jw_variant)
        print(json.dumps({'case': key, 'dir': case['dir'], 'data': case['data']}))
        return
    if args.pack:
        key, case = resolve_case(args.pack, args.jw_variant)
        try:
            ntasks_list = sorted({int(n) for n in args.pack_ntasks.split(',') if n.strip()})
        except ValueError:
            die('--pack-ntasks must be a comma list of integers')
        pack(key, case, ntasks_list, args.pack_dir)
        return

    if args.list:
        for k, c in CASES.items():
            print('{:14s} {}'.format(k, c['desc']))
        print('\naliases: ' + ', '.join('{}->{}'.format(a, t) for a, t in ALIASES.items()))
        return
    if not args.run_dir or not args.case:
        p.error('run_dir and case are required (or use --list)')

    key, case = resolve_case(args.case, args.jw_variant)

    mpas_root = os.getcwd()
    setup_py = os.path.join(mpas_root, 'testing_and_setup', 'atmosphere', 'setup_run_dir.py')
    if not os.path.isfile(setup_py):
        die('{} not found: run this from the root of an MPAS-Model tree'.format(setup_py))

    case_dir = os.path.join(CASES_ROOT, case['dir'])
    inputs = case_inputs(case)

    run_dir = os.path.abspath(args.run_dir)
    ntasks = args.ntasks or (GPUS_PER_NODE if args.gpu else case['ntasks'])
    duration = args.duration or case['duration']
    history = args.history or case['history']
    restart = args.restart or case.get('restart', 'none')

    # 1. Executables, physics tables, default namelist/streams
    cmd = [sys.executable, setup_py, '-a', run_dir] + (['-o'] if args.overwrite else [])
    r = subprocess.run(cmd)
    if r.returncode != 0:
        die('setup_run_dir.py failed')
    print('\nSetting up case {} ({})'.format(key, case_dir))
    print('----------------------------------------')

    # 2. Case input files
    for f in inputs:
        stage_and_link(f, case, run_dir)
    setup_partition(case, run_dir, ntasks)

    # 3. namelist.atmosphere
    nml_path = os.path.join(run_dir, 'namelist.atmosphere')
    with open(nml_path) as f:
        nml = f.read()
    settings = {
        'nhyd_model': {'config_start_time': "'{}'".format(case['start']),
                       'config_run_duration': "'{}'".format(duration)},
        'decomposition': {'config_block_decomp_file_prefix': "'{}.part.'".format(case['prefix'])},
        'restart': {'config_do_restart': 'false'},
    }
    for group, opts in case['nml'].items():
        settings.setdefault(group, {}).update(opts)
    for group, opts in settings.items():
        for opt, val in opts.items():
            nml = set_nml(nml, group, opt, val)
    for group, opt, val in nml_extra:
        nml = set_nml(nml, group, opt, val)
        print('  &{} {} = {}'.format(group, opt, val))
    with open(nml_path, 'w') as f:
        f.write(nml)
    print('Editing namelist.atmosphere')

    # streams.atmosphere
    st_path = os.path.join(run_dir, 'streams.atmosphere')
    with open(st_path) as f:
        st = f.read()
    st = set_stream(st, 'input', 'filename_template', case['init'])
    st = set_stream(st, 'restart', 'output_interval', restart)
    st = set_stream(st, 'output', 'output_interval', history)
    st = set_stream(st, 'diagnostics', 'output_interval', 'none')
    st = set_stream(st, 'surface', 'filename_template', case['sfc'] or 'sfc_update.nc')
    st = set_stream(st, 'surface', 'input_interval', 'none')
    st = set_stream(st, 'lbc_in', 'input_interval', case['lbc'] or 'none')
    for stream, attr, val in stream_extra:
        st = set_stream(st, stream, attr, val)
        print('  stream {}: {}="{}"'.format(stream, attr, val))
    with open(st_path, 'w') as f:
        f.write(st)
    print('Editing streams.atmosphere')

    # 4. Job script
    if not args.no_job:
        write_job(run_dir, os.path.basename(run_dir.rstrip('/')), args, ntasks)

    print('\nDone: {} ({} on {} {} tasks, run duration {})'.format(
        run_dir, key, ntasks, 'GPU' if args.gpu else 'CPU', duration))
    if not args.no_job:
        print('Submit with: qsub {}/run.pbs'.format(run_dir))


if __name__ == '__main__':
    main()
