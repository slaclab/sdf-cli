#!/bin/bash
#
# Runtime bootstrap for the coact-daemon image.
#
# Waits for the Slurm auth sidecar's socket (munged, or sackd for auth/slurm
# clusters; set SLURM_AUTH_SOCKET), checks the Slurm client, then execs
# the command it was given.  COACT_REQUIRE_SLURM=false skips the Slurm checks
# for workloads that never call sacct/sacctmgr (coactd userregistration),
# which then need neither the munge sidecar nor slurm.conf.
#
# There is no sssd: user and group lookups are local files only.  sacct's
# User column comes from slurmdbd, and the users the image itself needs
# (slurm, munge, coact-bot) are created in the Dockerfile.

set -euo pipefail

# munged's socket by default; /run/slurm/sack.socket for an auth/slurm cluster.
# MUNGE_SOCKET and MUNGE_WAIT_SECONDS are the older names, still honoured.
SLURM_AUTH_SOCKET="${SLURM_AUTH_SOCKET:-${MUNGE_SOCKET:-/run/munge/munge.socket.2}}"
SLURM_AUTH_WAIT_SECONDS="${SLURM_AUTH_WAIT_SECONDS:-${MUNGE_WAIT_SECONDS:-30}}"
COACT_REQUIRE_SLURM="${COACT_REQUIRE_SLURM:-true}"

log()  { printf '[entrypoint] %s\n' "$*" >&2; }
warn() { printf '[entrypoint] WARNING: %s\n' "$*" >&2; }

# --------------------------------------------------------------------------
# Slurm client
#
# munged (or sackd) runs in a sidecar; wait for its socket rather than
# letting sacct fail to authenticate.
# --------------------------------------------------------------------------
check_slurm() {
    waited=0
    while ! [ -S "$SLURM_AUTH_SOCKET" ]; do
        if [ "$waited" -ge "$SLURM_AUTH_WAIT_SECONDS" ]; then
            warn "no Slurm auth socket at ${SLURM_AUTH_SOCKET} after ${SLURM_AUTH_WAIT_SECONDS}s; is the munged/sackd sidecar running?"
            exit 1
        fi
        sleep 1
        waited=$(( waited + 1 ))
    done
    log "Slurm auth socket present at ${SLURM_AUTH_SOCKET}"

    if [ ! -r "${SLURM_CONF:-/run/slurm/conf/slurm.conf}" ]; then
        warn "no readable slurm.conf at ${SLURM_CONF:-/run/slurm/conf/slurm.conf}; is the slurm-conf ConfigMap mounted?"
        exit 1
    fi
    log "slurm.conf found at ${SLURM_CONF:-/run/slurm/conf/slurm.conf}"

    if ! command -v sacct >/dev/null 2>&1; then
        warn "sacct not on PATH (${PATH})"
        exit 1
    fi
    # After the conf check: even `sacct -V` parses slurm.conf.  Checked
    # explicitly: set -e does not catch a failure inside an argument.
    if ! slurm_version=$(sacct -V); then
        warn "sacct cannot load ${SLURM_CONF:-/run/slurm/conf/slurm.conf}"
        exit 1
    fi
    log "slurm client: ${slurm_version}"
}

case "$COACT_REQUIRE_SLURM" in
    true)  check_slurm ;;
    false) log "COACT_REQUIRE_SLURM=false: skipping the munge and Slurm client checks" ;;
    *)     warn "COACT_REQUIRE_SLURM must be true or false, not '${COACT_REQUIRE_SLURM}'"
           exit 1 ;;
esac

# `exec` with no arguments is a silent no-op that would exit 0 -- a green
# CronJob run, or a Deployment pod, that did nothing at all.
if [ "$#" -eq 0 ]; then
    warn "no command given; nothing to run"
    exit 1
fi

log "exec: $*"
exec "$@"
