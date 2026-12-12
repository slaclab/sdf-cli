#!/bin/bash
#
# Entry point of a coact-fs-provision Job (COACTD_FS_PROVISIONER=k8s-job).
#
#   fs-provision.sh <playbook> <comma-separated tags> <extravars JSON>
#
# coactd validates every argument before creating the Job; the cheap checks
# are repeated here because this runs as root (CHOWN, FOWNER, DAC_OVERRIDE and
# FSETID only).  The playbook's filesystem tasks run on localhost with no
# become, no LDAP and no SSH; coact_become/coact_skip_ldap are passed last so
# the extravars cannot override them.  The exit code is the Job's result.

PROJECT_DIR=/app/ansible-runner/project

die() { printf '[fs-provision] %s\n' "$*" >&2; exit 64; }

# Fail closed unless every /sdf or /fs mount is the native weka client: on an
# NFS client root is squashed, and a hostPath on the wrong node is local disk.
# Bind mounts report the underlying fstype.
check_weka_mounts() {
    local mounts=0 f mountpoint fstype i
    # mountinfo: field 5 is the mount point; the fstype follows the "-" separator.
    while read -r -a f; do
        mountpoint=${f[4]} fstype=
        for ((i = 6; i < ${#f[@]} - 1; i++)); do
            [ "${f[i]}" = "-" ] && { fstype=${f[i + 1]}; break; }
        done
        case "$mountpoint" in /sdf|/sdf/*|/fs|/fs/*) ;; *) continue ;; esac
        [ "$fstype" = wekafs ] || die "${mountpoint} is ${fstype:-unknown}, not wekafs"
        mounts=$((mounts + 1))
    done < "$1"
    [ "$mounts" -gt 0 ] || die "no /sdf or /fs mounts: nothing to provision"
}

# tests/test_fs_provision_script.py sources this file for check_weka_mounts.
[[ "${BASH_SOURCE[0]}" == "$0" ]] || return 0

set -euo pipefail

[ "$#" -eq 3 ] || die "usage: $0 <playbook> <tags> <extravars JSON>"
playbook=$1
tags=$2
extravars=$3

[[ "$playbook" =~ ^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*\.ya?ml$ ]] || die "bad playbook path: ${playbook}"
[[ "$tags" =~ ^[A-Za-z0-9_]+(,[A-Za-z0-9_]+)*$ ]] || die "bad tags: ${tags}"
[[ "$extravars" == \{*\} ]] || die "extravars must be a JSON object"

check_weka_mounts /proc/self/mountinfo

cd "$PROJECT_DIR"
[ -f "$playbook" ] || die "no playbook ${playbook} in ${PROJECT_DIR}"

# The root filesystem is read-only: Ansible writes only under TMPDIR (an
# emptyDir), and ansible.cfg's /var/log/ansible-run.log is not writable.
scratch="${TMPDIR:-/tmp}/ansible"
export HOME="${scratch}/home"
export ANSIBLE_HOME="${scratch}/home/.ansible"
export ANSIBLE_LOCAL_TEMP="${scratch}/tmp"
export ANSIBLE_REMOTE_TEMP="${scratch}/tmp"
export ANSIBLE_LOG_PATH=/dev/null
export ANSIBLE_RETRY_FILES_ENABLED=false
# Interpreter discovery on "localhost," would pick the platform python3, not
# the venv that has ansible's dependencies.
export ANSIBLE_PYTHON_INTERPRETER=/opt/venv/bin/python3
mkdir -p "$HOME" "$ANSIBLE_LOCAL_TEMP"

printf '[fs-provision] %s --tags %s (uid %s)\n' "$playbook" "$tags" "$(id -u)" >&2
exec ansible-playbook -i localhost, -c local "$playbook" \
    --tags "$tags" \
    -e "$extravars" \
    -e '{"coact_become": false, "coact_skip_ldap": true}'
