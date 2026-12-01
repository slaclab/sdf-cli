"""fs-provision.sh's native-weka check, run against fake mountinfo files."""

import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / 'fs-provision.sh'
TMPFS = '22 1 0:21 / /tmp rw - tmpfs tmpfs rw\n'
HOME = '30 22 0:50 /home/a/alice /sdf/home/a/alice rw,relatime - wekafs sdfhome rw\n'
SKEL = '31 22 0:51 /sw/scs/user/skel /sdf/sw/scs/user/skel ro,relatime - wekafs sdfhome rw\n'
NFS_HOME = '30 22 0:50 /home/a/alice /sdf/home/a/alice rw,relatime shared:5 - nfs4 server:/home rw\n'


def run(tmp_path, mountinfo):
    (tmp_path / 'mountinfo').write_text(mountinfo)
    env = dict(os.environ, COACT_FS_MOUNTINFO=str(tmp_path / 'mountinfo'),
               COACT_ANSIBLE_PROJECT_DIR=str(tmp_path), TMPDIR=str(tmp_path))
    return subprocess.run(['bash', str(SCRIPT), 'coact/add_user.yaml', 'home,facility', '{}'],
                          env=env, capture_output=True, text=True)


def test_all_weka_passes_the_check(tmp_path):
    r = run(tmp_path, TMPFS + HOME + SKEL)
    # gets past the mount check to the next one (there is no playbook here)
    assert r.returncode == 64 and 'no playbook' in r.stderr


@pytest.mark.parametrize('mountinfo', [TMPFS + NFS_HOME + SKEL, TMPFS + SKEL + NFS_HOME])
def test_any_non_weka_sdf_mount_fails(tmp_path, mountinfo):
    r = run(tmp_path, mountinfo)
    assert r.returncode == 64 and '/sdf/home/a/alice is nfs4, not wekafs' in r.stderr


def test_no_sdf_mounts_fails(tmp_path):
    r = run(tmp_path, TMPFS)
    assert r.returncode == 64 and 'no /sdf or /fs mounts' in r.stderr
