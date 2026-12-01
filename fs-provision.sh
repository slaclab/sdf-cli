#!/bin/bash
#
# Entry point of a coact-fs-provision Job (COACTD_FS_PROVISIONER=k8s-job).
#
#   fs-provision.sh <playbook> <comma-separated tags> <extravars JSON>
#
# coactd creates the Job (modules/fsjob.py) after validating every argument.
# The checks here repeat the cheap ones, because this runs as root (with
# only CHOWN, FOWNER, DAC_OVERRIDE and FSETID) on whatever args the Job has.
#
# Runs the playbook's filesystem tasks on localhost, with no become, no LDAP
# (coact_skip_ldap: the uid/gid/home facts come in the extravars) and no SSH.
# These two are passed last, so the daemon's extravars cannot override them.
# The exit code is ansible-playbook's, so it is the Job's result.

set -euo pipefail

PROJECT_DIR="${COACT_ANSIBLE_PROJECT_DIR:-/app/ansible-runner/project}"

die() { printf '[fs-provision] %s\n' "$*" >&2; exit 64; }

[ "$#" -eq 3 ] || die "usage: $0 <playbook> <tags> <extravars JSON>"
playbook=$1
tags=$2
extravars=$3

[[ "$playbook" =~ ^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*\.ya?ml$ ]] || die "bad playbook path: ${playbook}"
[[ "$tags" =~ ^[A-Za-z0-9_]+(,[A-Za-z0-9_]+)*$ ]] || die "bad tags: ${tags}"
[[ "$extravars" == \{*\} ]] || die "extravars must be a JSON object"

# Fail closed unless every filesystem the Job mounts under /sdf or /fs is the
# native weka client: on an NFS client root is squashed (chown fails part-way)
# and a hostPath on the wrong node is just the node's local disk.  Bind mounts
# (/sdf/sw, the per-request subPaths) report the underlying fstype.
# COACT_FS_MOUNTINFO exists for the tests only.
required_fstype=wekafs
mounts=0
# mountinfo: field 5 is the mount point; the fstype follows the "-" separator.
while read -r -a f; do
    mountpoint=${f[4]} fstype=
    for ((i = 6; i < ${#f[@]} - 1; i++)); do
        [ "${f[i]}" = "-" ] && { fstype=${f[i + 1]}; break; }
    done
    case "$mountpoint" in /sdf|/sdf/*|/fs|/fs/*) ;; *) continue ;; esac
    [ "$fstype" = "$required_fstype" ] || die "${mountpoint} is ${fstype:-unknown}, not ${required_fstype}"
    mounts=$((mounts + 1))
done < "${COACT_FS_MOUNTINFO:-/proc/self/mountinfo}"
[ "$mounts" -gt 0 ] || die "no /sdf or /fs mounts: nothing to provision"

cd "$PROJECT_DIR"
[ -f "$playbook" ] || die "no playbook ${playbook} in ${PROJECT_DIR}"

# readOnlyRootFilesystem: everything Ansible writes goes under a writable
# TMPDIR (an emptyDir in the Job template).  The project's ansible.cfg logs to
# /var/log/ansible-run.log, which is not writable here.
scratch="${TMPDIR:-/tmp}/ansible"
export HOME="${scratch}/home"
export ANSIBLE_HOME="${scratch}/home/.ansible"
export ANSIBLE_LOCAL_TEMP="${scratch}/tmp"
export ANSIBLE_REMOTE_TEMP="${scratch}/tmp"
export ANSIBLE_LOG_PATH="${ANSIBLE_LOG_PATH:-${scratch}/ansible.log}"
export ANSIBLE_RETRY_FILES_ENABLED=false
# An explicit "localhost," inventory entry does interpreter discovery, which
# would find the platform python3, not the venv that has ansible's deps.
export ANSIBLE_PYTHON_INTERPRETER="${ANSIBLE_PYTHON_INTERPRETER:-/opt/venv/bin/python3}"
mkdir -p "$HOME" "$ANSIBLE_LOCAL_TEMP"

printf '[fs-provision] %s --tags %s (uid %s)\n' "$playbook" "$tags" "$(id -u)" >&2
exec ansible-playbook -i localhost, -c local "$playbook" \
    --tags "$tags" \
    -e "$extravars" \
    -e '{"coact_become": false, "coact_skip_ldap": true}'
