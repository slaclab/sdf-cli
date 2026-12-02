#!/bin/bash
#
# Pod-local sackd for clusters with AuthType=auth/slurm (slurm-int); the munge
# equivalent is munge-sidecar.sh.  sackd holds slurm.key and serves
# credentials on sack.socket; the job container shares only the socket.
#
#   sackd-sidecar.sh init   root, CAP_CHOWN only: copy the key from the Secret
#                           into a slurm-owned 0700 directory (sackd rejects
#                           the Secret's root-owned file) and prepare the
#                           socket directory.
#   sackd-sidecar.sh run    SlurmUser: run sackd in the foreground.

set -euo pipefail

SLURM_KEY_SOURCE=/run/slurm-key-secret/slurm.key
SLURM_KEY_DIR=/run/slurm-key
# sack.socket's directory, shared with the job container.
export RUNTIME_DIRECTORY=/run/slurm

log() { printf '[sackd-sidecar] %s\n' "$*" >&2; }

init() {
    if [ ! -s "$SLURM_KEY_SOURCE" ]; then
        log "no slurm.key at ${SLURM_KEY_SOURCE}; is the coact-daemon-slurm-key secret synced?"
        exit 1
    fi

    # Own as root, chmod, then hand to slurm: chmod on a file root does not own needs CAP_FOWNER.
    chown root:root "$SLURM_KEY_DIR" "$RUNTIME_DIRECTORY"
    chmod 0700 "$SLURM_KEY_DIR"
    # Clients (coact-bot) must reach sack.socket; sackd sets the socket's own mode.
    chmod 0755 "$RUNTIME_DIRECTORY"
    install -m 0600 "$SLURM_KEY_SOURCE" "$SLURM_KEY_DIR/slurm.key"
    chown slurm:slurm "$SLURM_KEY_DIR/slurm.key" "$SLURM_KEY_DIR" "$RUNTIME_DIRECTORY"

    log "slurm.key installed in ${SLURM_KEY_DIR}; runtime directory ${RUNTIME_DIRECTORY} prepared"
}

run() {
    local conf="${SLURM_CONF:-/etc/slurm/slurm.conf}"
    [ -r "$conf" ] || { log "no readable slurm.conf at ${conf}"; exit 1; }
    log "starting sackd (RUNTIME_DIRECTORY=${RUNTIME_DIRECTORY}, conf ${conf})"
    # Not exec: sackd as PID 1 would ignore the SIGTERM that stops a native
    # sidecar (it only handles SIGINT), delaying every Job by the grace period.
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
