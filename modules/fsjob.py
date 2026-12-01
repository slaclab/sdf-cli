"""
The k8s-job filesystem provisioner for coactd (COACTD_FS_PROVISIONER=k8s-job).

The registration Deployment runs as coact-bot with no capabilities, so it
cannot make a directory owned by another uid.  The filesystem half of a
playbook (sdf-ansible's `coact_fs` tasks: home, scratch, ssh key, facility
user dirs, repo/experiment dirs) instead runs in a short-lived Job, one per
playbook invocation, with root inside the container and only CHOWN, FOWNER,
DAC_OVERRIDE and FSETID.  The Job holds no credentials: everything it needs
arrives as validated extravars in its container's args.

The Job manifest is a template owned by the deploy repo, mounted from the
ConfigMap `coact-fs-job-template` at /etc/coact/fs-job-template.yaml.  This
module sets only metadata.generateName, the request-id label, the first
container's args and that container's per-request mounts (contract v3: each
directory in sdf-ansible's coact_fs_paths as a subPath of its class PVC at the
same absolute path, never a class root; unused catalog volumes are removed,
see plan_mounts), then creates the Job, waits for it, logs its pod log tail,
and raises FsJobFailed unless it succeeded.  Finished Jobs are left for the
template's ttlSecondsAfterFinished; a Job that times out is deleted, so it
cannot keep changing the filesystem after its request was marked Incomplete.

The daemon's ServiceAccount needs only: jobs create/get/list/watch/delete,
pods get/list, pods/log get.
"""

import copy
import json
import os
import re
import time
from pathlib import Path
from typing import Any, Callable, Optional

import yaml
from loguru import logger

DEFAULT_TEMPLATE_PATH = '/etc/coact/fs-job-template.yaml'
DEFAULT_TIMEOUT = 600
DEFAULT_POLL_INTERVAL = 5.0
DEFAULT_LOG_TAIL_LINES = 50
NAMESPACE_FILE = '/var/run/secrets/kubernetes.io/serviceaccount/namespace'

FS_PROVISION_SCRIPT = '/app/fs-provision.sh'
GENERATE_NAME = 'coact-fs-'
REQUEST_ID_LABEL = 'coact.slac.stanford.edu/request-id'

USERNAME_RE = re.compile(r'^[a-z][a-z0-9_-]{0,31}$')
NAME_RE = re.compile(r'^[A-Za-z0-9_-]+$')
# groupName is '' for facilities that get no Grouper group.
GROUP_NAME_RE = re.compile(r'^[A-Za-z0-9_-]*$')
SHELL_RE = re.compile(r'^/[A-Za-z0-9_./-]+$')
PLAYBOOK_RE = re.compile(r'^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*\.ya?ml$')
TAGS_RE = re.compile(r'^[A-Za-z0-9_]+(,[A-Za-z0-9_]+)*$')
LABEL_VALUE_RE = re.compile(r'^[A-Za-z0-9]([A-Za-z0-9._-]{0,61}[A-Za-z0-9])?$')
MIN_ID = 1000
MAX_GECOS = 256
HOME_ROOT = '/sdf/home/'

# fs-provision.sh sets these itself, after the daemon's extravars, so the
# daemon must never try to.
RESERVED = ('coact_become', 'coact_skip_ldap')

# Set by build_job from the request's mount plan, never by the caller.
FS_PATHS_VAR = 'coact_fs_paths'

# Job annotation, JSON {volume name: root path}: the catalog of class PVCs the
# Job may mount from, and where each one's root sits in the filesystem.
FS_ROOTS_ANNOTATION = 'coact.slac.stanford.edu/fs-roots'
# The pod labels the host Kyverno policy admits class-PVC pods by.
POD_LABELS = {
    'app.kubernetes.io/name': 'coact-fs-provision',
    'app.kubernetes.io/component': 'fs-job',
}
# One path component: no '.', '..', empty or odd characters.
PATH_COMPONENT_RE = re.compile(r'[A-Za-z0-9._@+-]+')  # fullmatch; '.' and '..' refused separately


class FsJobError(Exception):
    """The Job could not be built, created or watched."""


class FsJobFailed(FsJobError):
    """The Job ran and did not succeed (or did not finish in time)."""


# ---------------------------------------------------------------------------
# validation
# ---------------------------------------------------------------------------

def _username(key: str, v: Any) -> str:
    if not isinstance(v, str) or not USERNAME_RE.match(v):
        raise ValueError(f"{key}={v!r} is not a valid username")
    return v


def _name(key: str, v: Any, rx=NAME_RE) -> str:
    if not isinstance(v, str) or not rx.match(v):
        raise ValueError(f"{key}={v!r} must match {rx.pattern}")
    return v


def _id(key: str, v: Any, minimum: int = MIN_ID) -> int:
    # ldap facts arrive as strings ("12345"); bools are ints in Python.
    if isinstance(v, bool):
        raise ValueError(f"{key}={v!r} is not a uid/gid")
    try:
        n = int(v)
    except (TypeError, ValueError):
        raise ValueError(f"{key}={v!r} is not a uid/gid") from None
    if str(n) != str(v).strip() or n < minimum:
        raise ValueError(f"{key}={v!r} must be an integer >= {minimum}")
    return n


def _facility_uid(key: str, v: Any) -> int:
    """A fixed facility or per-request uid: any non-root uid (>= 1)."""
    return _id(key, v, minimum=1)


def _facility_gid(key: str, v: Any) -> int:
    """A fixed facility or per-request gid: some facility groups are below 1000, so >= 0."""
    return _id(key, v, minimum=0)


def _optional_id(key: str, v: Any) -> Optional[int]:
    # add_repo.yaml takes gidNumber=None for facilities without Grouper.
    return None if v is None else _id(key, v)


def _homedir(key: str, v: Any) -> str:
    if not isinstance(v, str) or not v.startswith(HOME_ROOT) or os.path.normpath(v) != v \
            or not re.match(r'^[A-Za-z0-9_./-]+$', v):
        raise ValueError(f"{key}={v!r} must be a normalised path under {HOME_ROOT}")
    return v


def _shell(key: str, v: Any) -> str:
    if not isinstance(v, str) or not SHELL_RE.match(v) or '..' in v:
        raise ValueError(f"{key}={v!r} is not a shell path")
    return v


def _gecos(key: str, v: Any) -> str:
    if not isinstance(v, str) or len(v) > MAX_GECOS or any(ord(c) < 32 or ord(c) == 127 for c in v):
        raise ValueError(f"{key} must be printable text of at most {MAX_GECOS} characters")
    return v


def _bool(key: str, v: Any) -> bool:
    if not isinstance(v, bool):
        raise ValueError(f"{key}={v!r} must be a boolean")
    return v


def _repo_users(key: str, v: Any) -> list:
    if not isinstance(v, list):
        raise ValueError(f"{key} must be a list of usernames")
    out = []
    for u in v:
        if isinstance(u, dict):
            # {username, uidNumber}: allowed for the fs tasks if they ever need uids.
            if set(u) - {'username', 'uidNumber'}:
                raise ValueError(f"{key} entry {u!r} has unexpected keys")
            entry = {'username': _username(f'{key}.username', u.get('username'))}
            if 'uidNumber' in u:
                entry['uidNumber'] = _id(f'{key}.uidNumber', u['uidNumber'])
            out.append(entry)
        else:
            out.append(_username(key, u))
    return out


# Every extravar the Job may receive, and how to check it.  Anything else is
# rejected: the Job's args are the only input to a root container.
VALIDATORS: dict = {
    'user': _username,
    'user_facility': _name,
    'facility': _name,
    'repo': _name,
    'repo_principal': _username,
    'repo_users': _repo_users,
    'gidNumber': _optional_id,
    'groupName': lambda k, v: _name(k, v, GROUP_NAME_RE),
    'force_copy_skel': _bool,
    'ldap_user_uidNumber': _id,
    'ldap_user_gidNumber': _id,
    'ldap_user_homedir': _homedir,
    'ldap_user_default_shell': _shell,
    'ldap_user_gecos': _gecos,
    # fixed facility ids (COACTD_FACILITY_IDS, see load_facility_ids)
    'lcls_psdatmgr_uid': _facility_uid,
    'lcls_ps_data_gid': _facility_gid,
    'lcls_instr_gid': _facility_gid,
    'cryoem_cryo_daq_uid': _facility_uid,
    'cryoem_cryo_data_gid': _facility_gid,
    'fermi_glast_pipeline_gid': _facility_gid,
    'rubin_users_gid': _facility_gid,
    # per-request ids from add_repo.yaml's 'gather repo fs ids' task
    'lcls_repo_gid': _facility_gid,
    'repo_principal_uidNumber': _facility_uid,
}


def validate_extravars(extravars: dict) -> dict:
    """Check every extravar for the Job and return a normalised copy (uids/gids as ints)."""
    out = {}
    for key, value in extravars.items():
        if key in RESERVED:
            raise ValueError(f"{key} is set by fs-provision.sh, not by the daemon")
        if key == FS_PATHS_VAR:
            raise ValueError(f"{key} is set from the request's mount plan, not passed as an extravar")
        if key not in VALIDATORS:
            raise ValueError(f"unexpected extravar {key!r} for the filesystem Job")
        out[key] = VALIDATORS[key](key, value)
    if 'user' in out and 'ldap_user_homedir' in out \
            and os.path.basename(out['ldap_user_homedir']) != out['user']:
        raise ValueError(f"ldap_user_homedir {out['ldap_user_homedir']!r} does not end in {out['user']!r}")
    return out


def validate_playbook(playbook: str) -> str:
    if not isinstance(playbook, str) or not PLAYBOOK_RE.match(playbook):
        raise ValueError(f"playbook {playbook!r} must be a relative .yaml/.yml path inside the project")
    return playbook


def validate_tags(tags: str) -> str:
    if not isinstance(tags, str) or not TAGS_RE.match(tags):
        raise ValueError(f"tags {tags!r} must be a comma-separated list of tag names")
    return tags


def validate_request_id(request_id: str) -> str:
    if not isinstance(request_id, str) or not LABEL_VALUE_RE.match(request_id):
        raise ValueError(f"request id {request_id!r} is not a valid label value")
    return request_id


# ---------------------------------------------------------------------------
# fixed facility ids
# ---------------------------------------------------------------------------

class FacilityIdsError(ValueError):
    """The facility ids file is unusable, or a request needs an id it does not have."""


# The facility ids file (deploy ConfigMap coact-facility-ids, key
# facility-ids.yaml), facility -> the scalar keys it must define.  lcls also
# has lcls_instr_gids: {<first 3 letters of the repo>: gid}.
FACILITY_ID_KEYS = {
    'lcls': ('lcls_psdatmgr_uid', 'lcls_ps_data_gid'),
    'cryoem': ('cryoem_cryo_daq_uid', 'cryoem_cryo_data_gid'),
    'fermi': ('fermi_glast_pipeline_gid',),
    'rubin': ('rubin_users_gid',),
}
LCLS_INSTR_GIDS = 'lcls_instr_gids'
INSTR_RE = re.compile(r'^[a-z0-9]{3}$')


def check_facility_ids(ids: Any, path: str = 'facility ids') -> dict:
    """Validate a parsed facility ids file; return it with every id as an int."""
    if not isinstance(ids, dict):
        raise FacilityIdsError(f"{path} must be a mapping of facility -> ids")
    unknown = set(ids) - set(FACILITY_ID_KEYS)
    if unknown:
        raise FacilityIdsError(f"{path} has unknown facilities: {', '.join(sorted(map(str, unknown)))}")
    out = {}
    for facility, keys in FACILITY_ID_KEYS.items():
        entry = ids.get(facility)
        if not isinstance(entry, dict):
            raise FacilityIdsError(f"{path} has no ids for {facility}")
        allowed = set(keys) | ({LCLS_INSTR_GIDS} if facility == 'lcls' else set())
        extra = set(entry) - allowed
        if extra:
            raise FacilityIdsError(f"{path}: {facility} has unknown keys: {', '.join(sorted(map(str, extra)))}")
        try:
            clean = {}
            for key in keys:
                if key not in entry:
                    raise FacilityIdsError(f"{path}: {facility}.{key} is missing")
                clean[key] = VALIDATORS[key](f"{facility}.{key}", entry[key])
            if facility == 'lcls':
                instr = entry.get(LCLS_INSTR_GIDS)
                if not isinstance(instr, dict) or not instr:
                    raise FacilityIdsError(f"{path}: lcls.{LCLS_INSTR_GIDS} must be a non-empty mapping")
                clean[LCLS_INSTR_GIDS] = {}
                for name, gid in instr.items():
                    if not isinstance(name, str) or not INSTR_RE.match(name):
                        raise FacilityIdsError(f"{path}: lcls.{LCLS_INSTR_GIDS} key {name!r} "
                                               f"is not a 3-character instrument")
                    clean[LCLS_INSTR_GIDS][name] = _facility_gid(f"lcls.{LCLS_INSTR_GIDS}.{name}", gid)
        except FacilityIdsError:
            raise
        except ValueError as e:
            raise FacilityIdsError(f"{path}: {e}") from None
        out[facility] = clean
    return out


def load_facility_ids(path: str) -> dict:
    """Read and validate the facility ids file; raise FacilityIdsError if anything is missing or not an int."""
    try:
        ids = yaml.safe_load(Path(path).read_text())
    except (OSError, yaml.YAMLError) as e:
        raise FacilityIdsError(f"cannot read the facility ids file {path}: {e}") from e
    return check_facility_ids(ids, path)


def lcls_repo_has_experiment_dirs(repo: str) -> bool:
    """Mirrors sdf-ansible: ansible-role-s3df-repo skips repo 'default', and
    facilities/lcls.yaml skips 'data' and 'ps-*', so those repos need no instrument gid."""
    return repo != 'default' and repo != 'data' and not repo.startswith('ps-')


def facility_extravars(ids: dict, facility: str, repo: Optional[str] = None) -> dict:
    """The fixed ids a filesystem Job for this facility gets.

    Facilities with no entry get none.  For an lcls repo it also sets
    lcls_instr_gid from the instrument (repo[:3]); an unknown instrument
    raises, so the request ends Incomplete with that note.  lcls repos with no
    experiment dirs (default, data, ps-*) get no instrument gid.
    """
    fac = (facility or '').lower()
    entry = ids.get(fac)
    if not entry:
        return {}
    out = {k: v for k, v in entry.items() if k != LCLS_INSTR_GIDS}
    if fac == 'lcls' and repo is not None and lcls_repo_has_experiment_dirs(repo):
        instr = repo[:3].lower()
        gids = entry.get(LCLS_INSTR_GIDS) or {}
        if instr not in gids:
            raise FacilityIdsError(
                f"no gid for LCLS instrument {instr!r} (repo {repo}) in the facility ids file; "
                f"add lcls.{LCLS_INSTR_GIDS}.{instr} to the coact-facility-ids ConfigMap and re-approve")
        out['lcls_instr_gid'] = gids[instr]
    return out


# ---------------------------------------------------------------------------
# the manifest
# ---------------------------------------------------------------------------

def load_template(path: str = DEFAULT_TEMPLATE_PATH) -> dict:
    """Read and sanity-check the Job template the deploy repo mounts."""
    try:
        template = yaml.safe_load(Path(path).read_text())
    except OSError as e:
        raise FsJobError(f"cannot read the fs Job template {path}: {e}") from e
    check_template(template, path)
    return template


def check_template(template: Any, path: str = 'template') -> None:
    """Refuse a template that is not a Job, or that would hand the root pod a credential."""
    if not isinstance(template, dict) or template.get('apiVersion') != 'batch/v1' or template.get('kind') != 'Job':
        raise FsJobError(f"{path} is not a batch/v1 Job")
    pod = (((template.get('spec') or {}).get('template') or {}).get('spec')) or {}
    containers = pod.get('containers') or []
    if not containers:
        raise FsJobError(f"{path} has no containers")
    if pod.get('automountServiceAccountToken') is not False:
        raise FsJobError(f"{path} must set automountServiceAccountToken: false")
    for v in pod.get('volumes') or []:
        sources = [v] + [s for s in ((v.get('projected') or {}).get('sources') or [])]
        if any('secret' in s or 'serviceAccountToken' in s for s in sources):
            raise FsJobError(f"{path} mounts a secret or token (volume {v.get('name')!r})")
    for c in containers + (pod.get('initContainers') or []):
        for e in c.get('env') or []:
            if 'secretKeyRef' in (e.get('valueFrom') or {}):
                raise FsJobError(f"{path} passes a secret in env {e.get('name')!r}")
        for e in c.get('envFrom') or []:
            if 'secretRef' in e:
                raise FsJobError(f"{path} passes a secret via envFrom")

    pod_meta = (((template.get('spec') or {}).get('template') or {}).get('metadata')) or {}
    labels = pod_meta.get('labels') or {}
    for k, v in POD_LABELS.items():
        if labels.get(k) != v:
            raise FsJobError(f"{path}: the pod template must carry label {k}={v} (the host admission policy matches it)")

    roots = template_fs_roots(template, path)
    for c in containers + (pod.get('initContainers') or []):
        for m in c.get('volumeMounts') or []:
            if m.get('name') in roots:
                raise FsJobError(f"{path}: container {c.get('name')!r} mounts catalog volume {m.get('name')!r}; "
                                 f"class volumes are mounted per request by the daemon, never by the template")


def _check_abs_path(what: str, p: Any) -> str:
    """An absolute, normalised path: no '.', '..', '//', trailing '/' or odd characters."""
    if not isinstance(p, str) or not p.startswith('/') or p == '/':
        raise ValueError(f"{what} {p!r} must be an absolute path below /")
    parts = p[1:].split('/')
    if not all(PATH_COMPONENT_RE.fullmatch(c) and c not in ('.', '..') for c in parts):
        raise ValueError(f"{what} {p!r} is not a normalised path (no '.', '..', '//', trailing '/', odd characters)")
    return p


def _pod_volumes(template: dict) -> list:
    return ((((template.get('spec') or {}).get('template') or {}).get('spec') or {}).get('volumes')) or []


def template_fs_roots(template: dict, path: str = 'template') -> dict:
    """The fs-roots annotation, checked: {volume name: root}, every volume a PVC in the template.

    Every PVC volume must be in the catalog (fail closed: a class PVC the
    daemon does not know about could not be mounted per request), and no root
    may lie inside another, so a mount path maps to exactly one volume.
    """
    raw = ((template.get('metadata') or {}).get('annotations') or {}).get(FS_ROOTS_ANNOTATION)
    if raw is None:
        raise FsJobError(f"{path} has no {FS_ROOTS_ANNOTATION} annotation")
    try:
        roots = json.loads(raw) if isinstance(raw, str) else None
    except ValueError as e:
        raise FsJobError(f"{path}: {FS_ROOTS_ANNOTATION} is not JSON: {e}") from e
    if not isinstance(roots, dict) or not roots:
        raise FsJobError(f"{path}: {FS_ROOTS_ANNOTATION} must be a non-empty JSON object {{volume: root}}")
    pvcs = {v.get('name') for v in _pod_volumes(template) if 'persistentVolumeClaim' in v}
    for name, root in roots.items():
        try:
            _check_abs_path(f"fs root for {name}", root)
        except ValueError as e:
            raise FsJobError(f"{path}: {e}") from e
        if name not in pvcs:
            raise FsJobError(f"{path}: fs root {name!r} is not a persistentVolumeClaim volume in the template")
    if pvcs - set(roots):
        raise FsJobError(f"{path}: PVC volumes {sorted(pvcs - set(roots))} have no entry in {FS_ROOTS_ANNOTATION}")
    by_root = sorted(roots.items(), key=lambda kv: kv[1])
    for (n1, r1), (n2, r2) in zip(by_root, by_root[1:]):
        if r2 == r1 or r2.startswith(r1 + '/'):
            raise FsJobError(f"{path}: fs roots {n1!r} ({r1}) and {n2!r} ({r2}) overlap")
    return roots


def check_fs_paths(entries: Any) -> list:
    """sdf-ansible's coact_fs_paths, checked: a list of {path, read_only}."""
    if not isinstance(entries, list):
        raise ValueError(f"{FS_PATHS_VAR} must be a list, not {type(entries).__name__}")
    out = []
    for e in entries:
        if not isinstance(e, dict) or set(e) != {'path', 'read_only'}:
            raise ValueError(f"{FS_PATHS_VAR} entry {e!r} must have exactly the keys path and read_only")
        if not isinstance(e['read_only'], bool):
            raise ValueError(f"{FS_PATHS_VAR} entry {e!r}: read_only must be a boolean")
        out.append({'path': _check_abs_path(f"{FS_PATHS_VAR} path", e['path']), 'read_only': e['read_only']})
    return out


def collapse_fs_paths(entries: list) -> list:
    """Drop entries inside another entry, keeping the outer one (read-only only if all of them are)."""
    kept: list = []
    for e in sorted(entries, key=lambda e: e['path']):
        outer = next((k for k in kept if e['path'] == k['path'] or e['path'].startswith(k['path'] + '/')), None)
        if outer is None:
            kept.append(dict(e))
        else:
            outer['read_only'] = outer['read_only'] and e['read_only']
    return kept


def plan_mounts(template: dict, entries: Any) -> list:
    """The request's mounts: [{name, mountPath, subPath, readOnly}], one per outermost path.

    Each path maps to the volume whose root is its longest proper prefix (on a
    '/' boundary, so /sdf/homeX never matches /sdf/home).  A path that is a
    root, or under no root, is refused: a Job never mounts a class root.
    """
    roots = template_fs_roots(template)
    volume_ro = {v['name']: bool((v.get('persistentVolumeClaim') or {}).get('readOnly'))
                 for v in _pod_volumes(template) if v.get('name') in roots}
    mounts = []
    for e in collapse_fs_paths(check_fs_paths(entries)):
        p = e['path']
        if p in roots.values():
            raise ValueError(f"{FS_PATHS_VAR} path {p} is a class root; a Job never mounts a whole class")
        matches = [(n, r) for n, r in roots.items() if p.startswith(r + '/')]
        if not matches:
            raise ValueError(f"{FS_PATHS_VAR} path {p} is under none of the Job's fs roots {sorted(roots.values())}")
        name, root = max(matches, key=lambda nr: len(nr[1]))
        mounts.append({'name': name, 'mountPath': p, 'subPath': p[len(root) + 1:],
                       'readOnly': e['read_only'] or volume_ro[name]})
    return mounts


def build_job(template: dict, request_id: str, playbook: str, tags: str, extravars: dict,
              fs_paths: Any) -> dict:
    """The Job manifest to submit.

    The template plus generateName, the request label, the args, and the
    request's own subPath mounts; catalog volumes no mount uses are removed.
    """
    check_template(template)
    request_id = validate_request_id(request_id)
    playbook = validate_playbook(playbook)
    tags = validate_tags(tags)
    extravars = validate_extravars(extravars)
    try:
        mounts = plan_mounts(template, fs_paths)
    except ValueError as e:
        raise FsJobError(str(e)) from e
    if not mounts:
        raise FsJobError(f"no {FS_PATHS_VAR} for {request_id}: there is nothing for a filesystem Job to do")
    extravars[FS_PATHS_VAR] = [{'path': m['mountPath'], 'read_only': m['readOnly']} for m in mounts]

    job = copy.deepcopy(template)
    meta = job.setdefault('metadata', {})
    meta.pop('name', None)
    meta['generateName'] = GENERATE_NAME
    meta['labels'] = dict(meta.get('labels') or {}, **{REQUEST_ID_LABEL: request_id})
    pod = job['spec']['template']['spec']
    container = pod['containers'][0]
    container['args'] = [FS_PROVISION_SCRIPT, playbook, tags, json.dumps(extravars, sort_keys=True)]
    container['volumeMounts'] = list(container.get('volumeMounts') or []) + mounts
    roots = template_fs_roots(template)
    used = {m['name'] for m in mounts}
    pod['volumes'] = [v for v in pod.get('volumes') or [] if v.get('name') not in roots or v.get('name') in used]
    return job


def read_namespace(path: str = NAMESPACE_FILE) -> str:
    try:
        return Path(path).read_text().strip()
    except OSError as e:
        raise FsJobError(f"cannot read the pod's namespace from {path}: {e}") from e


# ---------------------------------------------------------------------------
# running it
# ---------------------------------------------------------------------------

def _get(obj, *path, default=None):
    """Attribute or key access, so the kubernetes client's models and plain dicts both work."""
    for p in path:
        if obj is None:
            return default
        obj = obj.get(p) if isinstance(obj, dict) else getattr(obj, p, None)
    return default if obj is None else obj


def job_outcome(job) -> Optional[bool]:
    """True once the Job succeeded, False once it failed, None while it runs."""
    for c in _get(job, 'status', 'conditions', default=[]) or []:
        if _get(c, 'status') != 'True':
            continue
        if _get(c, 'type') == 'Complete':
            return True
        if _get(c, 'type') == 'Failed':
            return False
    return None


class FsJobRunner:
    """Create one filesystem Job, wait for it and report how it went."""

    def __init__(self,
                 template_path: Optional[str] = None,
                 namespace: Optional[str] = None,
                 timeout: Optional[float] = None,
                 poll_interval: float = DEFAULT_POLL_INTERVAL,
                 log_tail_lines: int = DEFAULT_LOG_TAIL_LINES,
                 batch_api=None,
                 core_api=None,
                 sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic,
                 log=logger):
        self.template_path = template_path or os.environ.get('COACTD_FS_JOB_TEMPLATE') or DEFAULT_TEMPLATE_PATH
        self.timeout = float(timeout if timeout is not None
                             else os.environ.get('COACTD_FS_JOB_TIMEOUT') or DEFAULT_TIMEOUT)
        self.poll_interval = poll_interval
        self.log_tail_lines = log_tail_lines
        self._namespace = namespace
        self._batch = batch_api
        self._core = core_api
        self.sleep = sleep
        self.clock = clock
        self.log = log

    @property
    def namespace(self) -> str:
        if not self._namespace:
            self._namespace = read_namespace()
        return self._namespace

    def _apis(self):
        if self._batch is None or self._core is None:
            from kubernetes import client, config
            config.load_incluster_config()
            self._batch = self._batch or client.BatchV1Api()
            self._core = self._core or client.CoreV1Api()
        return self._batch, self._core

    def plan(self, fs_paths: Any) -> list:
        """Check a request's coact_fs_paths against the template; return its mounts.

        Called right after the identity run, so a bad path list fails the
        request before coact is updated or a Job is created.
        """
        try:
            return plan_mounts(load_template(self.template_path), fs_paths)
        except ValueError as e:
            raise FsJobError(str(e)) from e

    def render(self, request_id: str, playbook: str, tags: str, extravars: dict, fs_paths: Any) -> dict:
        """The manifest run() would submit; touches no cluster."""
        return build_job(load_template(self.template_path), request_id, playbook, tags, extravars, fs_paths)

    def run(self, request_id: str, playbook: str, tags: str, extravars: dict, fs_paths: Any) -> str:
        """Run the Job to completion; return its name, or raise FsJobFailed / FsJobError."""
        manifest = self.render(request_id, playbook, tags, extravars, fs_paths)
        batch, _ = self._apis()
        ns = self.namespace
        try:
            created = batch.create_namespaced_job(namespace=ns, body=manifest)
        except Exception as e:
            raise FsJobError(f"could not create the filesystem Job for {request_id}: {e}") from e
        name = _get(created, 'metadata', 'name')
        self.log.info(f"created filesystem Job {ns}/{name} for {request_id}: {playbook} --tags {tags}")

        deadline = self.clock() + self.timeout
        while True:
            try:
                job = batch.read_namespaced_job(name=name, namespace=ns)
            except Exception as e:
                # A transient API error is not the Job failing; keep polling until the deadline.
                self.log.warning(f"could not read Job {name}: {e}")
                job = None
            outcome = job_outcome(job) if job is not None else None
            if outcome is True:
                self.log.info(f"filesystem Job {name} succeeded")
                self.log.info(f"Job {name} log tail:\n{self.log_tail(name)}")
                return name
            if outcome is False:
                tail = self.log_tail(name)
                self.log.error(f"filesystem Job {name} failed; log tail:\n{tail}")
                raise FsJobFailed(f"filesystem Job {name} failed: {self._last_line(tail)}")
            if self.clock() >= deadline:
                tail = self.log_tail(name)
                self.log.error(f"filesystem Job {name} did not finish in {self.timeout:.0f}s; "
                               f"deleting it. Log tail:\n{tail}")
                try:
                    batch.delete_namespaced_job(name=name, namespace=ns, propagation_policy='Background')
                except Exception as e:
                    self.log.warning(f"could not delete timed-out Job {name}: {e}")
                raise FsJobFailed(f"filesystem Job {name} did not finish in {self.timeout:.0f}s")
            self.sleep(self.poll_interval)

    def log_tail(self, job_name: str) -> str:
        """The last lines of the Job's newest pod's log, or a note saying why there are none."""
        _, core = self._apis()
        try:
            pods = _get(core.list_namespaced_pod(namespace=self.namespace, label_selector=f'job-name={job_name}'),
                        'items', default=[])
            if not pods:
                return '(no pod)'
            pod = max(pods, key=lambda p: str(_get(p, 'metadata', 'creation_timestamp', default='')))
            return core.read_namespaced_pod_log(name=_get(pod, 'metadata', 'name'), namespace=self.namespace,
                                                tail_lines=self.log_tail_lines) or '(empty log)'
        except Exception as e:
            return f'(could not read the pod log: {e})'

    @staticmethod
    def _last_line(tail: str) -> str:
        lines = [line for line in (tail or '').splitlines() if line.strip()]
        return lines[-1][:500] if lines else '(no log)'
