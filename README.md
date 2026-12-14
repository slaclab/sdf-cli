# SDF-CLI

This repo contains command line tools for the SDF: the CoactD daemons that enact approved Coact requests, and the Slurm job accounting importer.

# Development

The CLI is built on [click](https://click.palletsprojects.com/). `sdf_click.py` is the root command group; the `coact` (Slurm job accounting) and `coactd` (request daemons) groups are defined in `modules/coact.py` and `modules/coactd.py` and registered onto it, giving a noun-verb syntax ala git.


# Installation

Dependencies are managed with [uv](https://docs.astral.sh/uv/):

```
uv sync --all-extras
```

The Ansible playbooks live in the `ansible-runner/project` git submodule, which must be checked out before any playbook-running command works:

```
make update-sdf-ansible
```

Secrets are pulled from Vault into `etc/.secrets/`:

```
make secrets
```

Tests:

```
uv run pytest tests/ -v
```


# Usage

```
uv run ./sdf_click.py --help
```



# CoactD

to provide the microservice abstration of user and disk requests from coact, we provide a daemon in sdf-cli to enact the required workflows for new user and repo registrations.

to run, do

    ❯ SDF_COACT_URI=wss://coact-dev.slac.stanford.edu/graphql-service  uv run ./sdf_click.py coactd get

note that the uri scheme is wss.

## Where the filesystem work runs (`COACTD_FS_PROVISIONER`)

`userregistration` and `reporegistration` take `--fs-provisioner` (env `COACTD_FS_PROVISIONER`):

- `local` (default, bare metal): every playbook runs in-process.
- `k8s-job`: the daemon runs as coact-bot and makes its LDAP, Slurm and Grouper changes in-process with `COACTD_LDAP_PRINCIPAL` / `COACTD_LDAP_PASSWORD_FILE` (required unless `--dry-run`). The filesystem tags run in a per-request `coact-fs-provision` Job created by `modules/fsjob.py` from the template at `COACTD_FS_JOB_TEMPLATE`, with the fixed facility ids from `COACTD_FACILITY_IDS`. The Job mounts only the directories sdf-ansible's `gather fs paths` task lists, each as a `subPath` of its class PVC, runs `fs-provision.sh`, and holds no credentials. A failed or timed-out (`COACTD_FS_JOB_TIMEOUT`, default 600s) Job leaves the request Incomplete.

The template contract and the security boundary are described in coact-deploy, `kubernetes/overlays/dev/daemon/README.md`.

`--dry-run` runs no playbook, creates no Job and sends no Coact mutation. To test a real run on a few accounts, leave `--dry-run` off and set `COACTD_ONLY_USERS` (comma-separated usernames): only those users' requests are enacted, and every other request is handled as a dry run.
