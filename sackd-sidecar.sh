#!/bin/bash
#
# Pod-local sackd for the coact-daemon image, for Slurm clusters that use
# AuthType=auth/slurm (the k8s slurm-int instance) instead of munge.
#
# Slurm client commands on a host with no Slurm daemon authenticate through
# sackd ("Slurm Auth and Cred Kiosk Daemon"), which holds the cluster's
# slurm.key and serves credentials on sack.socket in its RUNTIME_DIRECTORY.
# The job container never sees the key: it only shares the socket directory.
# Two modes, run as two containers (the same split as munge-sidecar.sh):
#
#   sackd-sidecar.sh init   root init container.  Secret volumes are
#                           root-owned symlinks with a fixed mode, and sackd
#                           wants the key owned by SlurmUser and unreadable by
#                           anyone else, so this copies it into a slurm-owned
#                           0700 directory and prepares the socket directory.
#                           Needs only CAP_CHOWN.
#   sackd-sidecar.sh run    SlurmUser.  Runs sackd in the foreground as a
#                           native sidecar.  It needs no network: without
#                           --conf-server it reads the mounted slurm.conf and
#                           signs credentials locally with the key.

set -euo pipefail

SLURM_KEY_SOURCE="${SLURM_KEY_SOURCE:-/run/slurm-key-secret/slurm.key}"
SLURM_KEY_DIR="${SLURM_KEY_DIR:-/run/slurm-key}"
# sackd puts sack.socket (and its config cache) here; the job container
# mounts the same emptyDir at the same path.
export RUNTIME_DIRECTORY="${RUNTIME_DIRECTORY:-/run/slurm}"
SLURM_USER="${SLURM_USER:-slurm}"

log() { printf '[sackd-sidecar] %s\n' "$*" >&2; }

init() {
    if [ ! -s "$SLURM_KEY_SOURCE" ]; then
        log "no slurm.key at ${SLURM_KEY_SOURCE}; is the coact-daemon-slurm-key secret synced?"
        exit 1
    fi

    # Take ownership, chmod, then hand over: changing the mode of a file
    # root does not own would additionally need CAP_FOWNER.
    chown root:root "$SLURM_KEY_DIR" "$RUNTIME_DIRECTORY"
    chmod 0700 "$SLURM_KEY_DIR"
    # Clients (coact-bot) must reach sack.socket; sackd sets the socket's own mode.
    chmod 0755 "$RUNTIME_DIRECTORY"
    install -m 0600 "$SLURM_KEY_SOURCE" "$SLURM_KEY_DIR/slurm.key"
    chown "$SLURM_USER:$SLURM_USER" "$SLURM_KEY_DIR/slurm.key" "$SLURM_KEY_DIR" "$RUNTIME_DIRECTORY"

    log "slurm.key installed in ${SLURM_KEY_DIR}; runtime directory ${RUNTIME_DIRECTORY} prepared"
}

run() {
    local conf="${SLURM_CONF:-/etc/slurm/slurm.conf}"
    [ -r "$conf" ] || { log "no readable slurm.conf at ${conf}"; exit 1; }
    log "starting sackd (RUNTIME_DIRECTORY=${RUNTIME_DIRECTORY}, conf ${conf})"
    # Not exec: the sidecar's `command:` bypasses tini, so an exec'd sackd
    # would be PID 1, and PID 1 ignores SIGTERM unless it handles it -- sackd
    # only shuts down cleanly on SIGINT.  Kubernetes stops a native sidecar
    # with SIGTERM once the job container exits, so without this every Job
    # waited out terminationGracePeriodSeconds (30s) and then SIGKILLed sackd.
    /opt/slurm/slurm-curr/sbin/sackd -D \
        -f "$conf" \
        --key-file "$SLURM_KEY_DIR/slurm.key" &
    local pid=$! status=0
    trap 'log "stopping sackd"; kill -INT "$pid" 2>/dev/null || true' TERM INT
    # A trapped signal interrupts `wait`; wait again for sackd itself.
    wait "$pid" || status=$?
    if kill -0 "$pid" 2>/dev/null; then status=0; wait "$pid" || status=$?; fi
    exit "$status"
}

case "${1:-}" in
    init) init ;;
    run)  run ;;
    *)    log "usage: $0 init|run"; exit 2 ;;
esac
