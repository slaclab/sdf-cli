"""fs-provision.sh: the native-weka mount check and the argument checks."""

import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / 'fs-provision.sh'
TMPFS = '22 1 0:21 / /tmp rw - tmpfs tmpfs rw\n'
HOME = '30 22 0:50 /home/a/alice /sdf/home/a/alice rw,relatime - wekafs sdfhome rw\n'
SKEL = '31 22 0:51 /sw/scs/user/skel /sdf/sw/scs/user/skel ro,relatime - wekafs sdfhome rw\n'
NFS_HOME = '30 22 0:50 /home/a/alice /sdf/home/a/alice rw,relatime shared:5 - nfs4 server:/home rw\n'


def check(tmp_path, mountinfo):
    (tmp_path / 'mountinfo').write_text(mountinfo)
    return subprocess.run(['bash', '-c', 'source "$1" && check_weka_mounts "$2"',
                           'test', str(SCRIPT), str(tmp_path / 'mountinfo')],
                          capture_output=True, text=True)


def test_all_weka_passes(tmp_path):
    r = check(tmp_path, TMPFS + HOME + SKEL)
    assert r.returncode == 0, r.stderr


@pytest.mark.parametrize('mountinfo', [TMPFS + NFS_HOME + SKEL, TMPFS + SKEL + NFS_HOME])
def test_any_non_weka_sdf_mount_fails(tmp_path, mountinfo):
    r = check(tmp_path, mountinfo)
    assert r.returncode == 64 and '/sdf/home/a/alice is nfs4, not wekafs' in r.stderr


def test_no_sdf_mounts_fails(tmp_path):
    r = check(tmp_path, TMPFS)
    assert r.returncode == 64 and 'no /sdf or /fs mounts' in r.stderr


@pytest.mark.parametrize('args', [
    ['../etc/x.yaml', 'home', '{}'],
    ['coact/add_user.yaml', 'home;id', '{}'],
    ['coact/add_user.yaml', 'home', '[]'],
    ['coact/add_user.yaml', 'home'],
])
def test_bad_arguments_fail_before_any_mount_check(args):
    r = subprocess.run(['bash', str(SCRIPT), *args], capture_output=True, text=True)
    assert r.returncode == 64 and 'mount' not in r.stderr
