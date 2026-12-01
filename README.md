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

- `local` (default, bare metal): every playbook runs in-process, as before.
- `k8s-job` (the coact vcluster): the daemon runs as coact-bot with no capabilities and no SSH. LDAP, shell, Slurm and Grouper tasks run in-process with `coact_become=false` and the keytab and principal from `COACTD_LDAP_KEYTAB` / `COACTD_LDAP_PRINCIPAL`. The filesystem tags (`add_user.yaml` `home,facility`, with no `sshkey`: login nodes make those keys at first login; `add_repo.yaml` `coact_fs`) run in a `coact-fs-provision` Job that `modules/fsjob.py` creates from the template at `/etc/coact/fs-job-template.yaml` (`COACTD_FS_JOB_TEMPLATE`). The Job runs `/app/fs-provision.sh <playbook> <tags> <extravars JSON>`, gets no credentials, and the daemon waits up to `COACTD_FS_JOB_TIMEOUT` seconds (default 600) for it. A failed or timed-out Job leaves the request Incomplete.

In k8s-job mode the daemon also loads `COACTD_FACILITY_IDS` (the `coact-facility-ids` ConfigMap's `facility-ids.yaml`: fixed uids/gids for lcls, cryoem, fermi and rubin, plus `lcls_instr_gids` keyed by instrument) at startup, and refuses to start if a value is missing or not an int. Each Job gets its facility's ids. An lcls repo also gets `lcls_instr_gid` for `repo[:3]`; an unknown instrument leaves the request Incomplete. The per-request `lcls_repo_gid` / `repo_principal_uidNumber` come from add_repo.yaml's `gather repo fs ids` task in the in-process `coact_identity` run.

### What a Job mounts: per request, not per tree

A Job mounts only the directories its own request creates or changes. Nothing else is visible to it. sdf-ansible's `gather fs paths` task lists those directories as `coact_fs_paths: [{path, read_only}]`. The task runs in the in-process identity run: `add_user.yaml --tags ldap`, or `add_repo.yaml --tags coact_identity`. The daemon then:

- takes the list from the single ok event of that task. No event, a skip, or more than one ok event leaves the request Incomplete. An empty list means there is no filesystem work, so no Job is created.
- checks each path at once, before writing anything to coact. A path must be absolute and normalised (no `.`, `..`, `//` or trailing `/`), and `read_only` must be a boolean. Any path nested under another is dropped in favour of the outer one, which stays read-only only if both were.
- maps each path to its class PVC. It picks the longest root in the Job template's `coact.slac.stanford.edu/fs-roots` annotation (JSON `{volume: root}`) that is a prefix of the path on a `/` boundary, so `/sdf/homeX` never matches `/sdf/home`. A path that is itself a root, or falls under no root, is refused.
- mounts each path as a `subPath` of its PVC at the same absolute path. The mount is read-only if the entry or the volume is (`sdf-sw-scs` always is). The daemon removes every catalog volume that no mount uses, and passes the final list to the Job as the extravar `coact_fs_paths`.

So a Job for a new user sees that user's (empty) home and scratch, plus the read-only skel, and nobody else's. The template is checked at startup and the daemon fails closed. The template must:

- not mount any catalog volume itself;
- have an fs-roots annotation that parses;
- give each root as a PVC volume in the template;
- give every PVC volume a root;
- have no root inside another;
- carry the pod labels `app.kubernetes.io/name=coact-fs-provision` and `app.kubernetes.io/component=fs-job`, which the host Kyverno policy matches.

Labels come only from the template and the validated request id; extravars cannot set them.

These per-request mounts are not the security boundary on their own. Anyone who can create pods in the coact-dev vcluster can forge those labels. The real boundary is four things together:

- vcluster RBAC (who can create pods there);
- the per-vcluster storage-class allowlist;
- the host admission policy (class PVCs only for those labels, and only with a non-empty `subPath`);
- this per-request path list.

The following are UNVERIFIED:

- that kubelet creates a missing `subPath` leaf (as root, mode believed 0750);
- that kubelet refuses a `subPath` that resolves through a symlink, so a listed path containing a symlink fails the Job;
- that Kyverno label matching works on vcluster-synced pods.

The daemon's ServiceAccount needs jobs create/get/list/watch/delete, pods get/list and pods/log get. The SSSD cache flush on the login nodes is gone; new users appear there when the cache expires.

To see the Job manifest a sample UserAccount would submit, without a cluster:

    uv run --extra test pytest tests/test_fs_provisioner.py::test_render_sample_user_account_job -s
