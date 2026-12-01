"""
The k8s-job filesystem provisioner (modules/fsjob.py), against a mocked
Kubernetes API: template loading and checks, extravar validation, the args
shape, and success / failure / timeout handling.  Nothing talks to a cluster.
"""

import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import yaml

from modules import fsjob
from modules.fsjob import (
    FsJobError,
    FsJobFailed,
    FsJobRunner,
    build_job,
    load_template,
    validate_extravars,
)

TEMPLATE_PATH = str(Path(__file__).parent / 'fixtures' / 'fs-job-template.yaml')

USER_VARS = {
    'user': 'alice',
    'user_facility': 'lcls',
    'force_copy_skel': False,
    'ldap_user_uidNumber': '12345',
    'ldap_user_gidNumber': '1126',
    'ldap_user_homedir': '/sdf/home/a/alice',
    'ldap_user_default_shell': '/bin/bash',
    'ldap_user_gecos': 'Alice Example',
}
REPO_VARS = {
    'facility': 'cryoem', 'repo': 'ct-test', 'repo_principal': 'alice', 'repo_users': ['alice', 'bob'],
    'gidNumber': '54321', 'groupName': 'sdf-cryoem-ct-test',
}

# coact_fs_paths, as sdf-ansible's 'gather fs paths' would list them
# (best reading of the playbooks; reconcile with t5p's report).
SKEL = {'path': '/sdf/sw/scs/user/skel', 'read_only': True}
USER_PATHS = [
    {'path': '/sdf/home/a/alice', 'read_only': False},
    {'path': '/sdf/scratch/users/a/alice', 'read_only': False},
    SKEL,
]
REPO_PATHS = [
    {'path': '/sdf/data/cryoem/g/ct-test', 'read_only': False},
    # the parent of the repo symlink, rw (t5p v3; pending Ryan's call)
    {'path': '/sdf/group/cryoem/g', 'read_only': False},
]


@pytest.fixture
def template():
    return load_template(TEMPLATE_PATH)


# ---------------------------------------------------------------------------
# template
# ---------------------------------------------------------------------------

class TestTemplate:

    def test_loads_the_fixture(self, template):
        assert template['kind'] == 'Job'

    def test_missing_file(self, tmp_path):
        with pytest.raises(FsJobError, match='cannot read'):
            load_template(str(tmp_path / 'nope.yaml'))

    def test_not_a_job(self, tmp_path, template):
        p = tmp_path / 't.yaml'
        p.write_text(yaml.safe_dump(dict(template, kind='Deployment')))
        with pytest.raises(FsJobError, match='not a batch/v1 Job'):
            load_template(str(p))

    def mutate(self, template, f):
        t = copy.deepcopy(template)
        f(t['spec']['template']['spec'])
        return t

    @pytest.mark.parametrize('change, match', [
        (lambda p: p.pop('automountServiceAccountToken'), 'automountServiceAccountToken'),
        (lambda p: p['volumes'].append({'name': 'pw', 'secret': {'secretName': 'coact-daemon'}}), 'secret'),
        (lambda p: p['volumes'].append({'name': 'tok', 'projected': {'sources': [{'serviceAccountToken': {}}]}}),
         'secret or token'),
        (lambda p: p['containers'][0]['env'].append(
            {'name': 'COACT_PASSWORD', 'valueFrom': {'secretKeyRef': {'name': 'x', 'key': 'y'}}}), 'secret in env'),
        (lambda p: p['containers'][0].setdefault('envFrom', []).append({'secretRef': {'name': 'x'}}), 'envFrom'),
        (lambda p: p.update(containers=[]), 'no containers'),
    ], ids=['automount', 'secret-volume', 'projected-token', 'secret-env', 'secret-envFrom', 'no-containers'])
    def test_refuses_a_template_that_hands_over_credentials(self, template, change, match):
        with pytest.raises(FsJobError, match=match):
            build_job(self.mutate(template, change), 'req1', 'coact/add_user.yaml', 'home', USER_VARS, USER_PATHS)


# ---------------------------------------------------------------------------
# validation
# ---------------------------------------------------------------------------

class TestValidation:

    def test_user_vars_normalised(self):
        v = validate_extravars(USER_VARS)
        assert v['ldap_user_uidNumber'] == 12345 and v['ldap_user_gidNumber'] == 1126
        assert v['user'] == 'alice'

    def test_repo_vars_normalised(self):
        v = validate_extravars(REPO_VARS)
        assert v['gidNumber'] == 54321
        assert v['repo_users'] == ['alice', 'bob']

    def test_repo_without_grouper(self):
        v = validate_extravars(dict(REPO_VARS, facility='lcls', repo='xppx12345', gidNumber=None, groupName=''))
        assert v['gidNumber'] is None and v['groupName'] == ''

    def test_repo_users_with_uids(self):
        v = validate_extravars(dict(REPO_VARS, repo_users=[{'username': 'bob', 'uidNumber': '23456'}]))
        assert v['repo_users'] == [{'username': 'bob', 'uidNumber': 23456}]

    @pytest.mark.parametrize('user', ['Alice', '1alice', 'al ice', 'alice;rm -rf /', '../root', '', 'a' * 33,
                                      'alice\n', None, 12345])
    def test_bad_user(self, user):
        with pytest.raises(ValueError, match='user'):
            validate_extravars(dict(USER_VARS, user=user))

    @pytest.mark.parametrize('uid', ['999', 0, '0', -1, 'abc', '12345abc', '1e5', 12.5, True, None, '0012345'])
    def test_bad_uid(self, uid):
        with pytest.raises(ValueError, match='ldap_user_uidNumber'):
            validate_extravars(dict(USER_VARS, ldap_user_uidNumber=uid))

    def test_bad_gid(self):
        with pytest.raises(ValueError, match='ldap_user_gidNumber'):
            validate_extravars(dict(USER_VARS, ldap_user_gidNumber='100'))

    @pytest.mark.parametrize('key, value', [
        ('facility', 'lcls/../etc'), ('repo', 'a b'), ('user_facility', ''), ('repo', None),
        ('groupName', 'x;y'), ('repo_principal', 'Bob'), ('repo_users', ['ok', 'Not-OK']), ('repo_users', 'alice'),
        ('repo_users', [{'username': 'bob', 'uid': 1}]), ('gidNumber', '12'),
    ])
    def test_bad_repo_values(self, key, value):
        with pytest.raises(ValueError):
            validate_extravars(dict(REPO_VARS, **{key: value}))

    @pytest.mark.parametrize('home', ['/root', '/sdf/home/a/../../etc/alice', '/sdf/home//a/alice', 'sdf/home/a/alice',
                                      '/sdf/home/a/bob', '/sdf/home/a/alice/'])
    def test_bad_homedir(self, home):
        with pytest.raises(ValueError, match='ldap_user_homedir'):
            validate_extravars(dict(USER_VARS, ldap_user_homedir=home))

    @pytest.mark.parametrize('key, value', [('ldap_user_default_shell', 'bash'),
                                            ('ldap_user_default_shell', '/bin/../bin/sh'),
                                            ('ldap_user_gecos', 'line\nbreak'), ('ldap_user_gecos', 'x' * 300),
                                            ('force_copy_skel', 'yes')])
    def test_bad_other_facts(self, key, value):
        with pytest.raises(ValueError, match=key):
            validate_extravars(dict(USER_VARS, **{key: value}))

    @pytest.mark.parametrize('key', ['coact_become', 'coact_skip_ldap'])
    def test_reserved_extravars(self, key):
        with pytest.raises(ValueError, match='set by fs-provision.sh'):
            validate_extravars(dict(USER_VARS, **{key: False}))

    @pytest.mark.parametrize('key', ['ldap_keytab', 'grouper_password_file', 'ansible_become_password',
                                     'coact_fs_host', 'ansible_python_interpreter'])
    def test_unknown_extravars_rejected(self, key):
        with pytest.raises(ValueError, match='unexpected extravar'):
            validate_extravars(dict(USER_VARS, **{key: 'x'}))

    @pytest.mark.parametrize('playbook', ['/etc/passwd.yaml', '../x.yaml', 'coact/../../x.yaml', 'coact/add_user',
                                          'coact/add user.yaml', '@vars.yaml'])
    def test_bad_playbook(self, template, playbook):
        with pytest.raises(ValueError, match='playbook'):
            build_job(template, 'req1', playbook, 'home', USER_VARS, USER_PATHS)

    @pytest.mark.parametrize('tags', ['', 'home,', 'home sshkey', 'home;id', 'all,--extra'])
    def test_bad_tags(self, template, tags):
        with pytest.raises(ValueError, match='tags'):
            build_job(template, 'req1', 'coact/add_user.yaml', tags, USER_VARS, USER_PATHS)

    @pytest.mark.parametrize('req_id', ['', 'has space', 'x' * 64, '-leading', None])
    def test_bad_request_id(self, template, req_id):
        with pytest.raises(ValueError, match='request id'):
            build_job(template, req_id, 'coact/add_user.yaml', 'home', USER_VARS, USER_PATHS)


# ---------------------------------------------------------------------------
# the manifest
# ---------------------------------------------------------------------------

class TestBuildJob:

    def test_shape(self, template):
        job = build_job(template, '6553f0c2a1b2c3d4e5f60718', 'coact/add_user.yaml', 'home,sshkey,facility',
                        USER_VARS, USER_PATHS)
        assert 'name' not in job['metadata']
        assert job['metadata']['generateName'] == 'coact-fs-'
        assert job['metadata']['labels'] == {
            'app': 'coact-daemon', 'component': 'fs-provision',
            'app.kubernetes.io/name': 'coact-fs-provision', 'app.kubernetes.io/component': 'fs-job',
            'coact.slac.stanford.edu/request-id': '6553f0c2a1b2c3d4e5f60718',
        }
        args = job['spec']['template']['spec']['containers'][0]['args']
        assert args[:3] == ['/app/fs-provision.sh', 'coact/add_user.yaml', 'home,sshkey,facility']
        assert len(args) == 4
        assert json.loads(args[3]) == dict(USER_VARS, ldap_user_uidNumber=12345, ldap_user_gidNumber=1126,
                                           coact_fs_paths=sorted(USER_PATHS, key=lambda e: e['path']))

    def test_only_generate_name_labels_args_mounts_and_volumes_change(self, template):
        job = build_job(template, 'req1', 'coact/add_repo.yaml', 'coact_fs', REPO_VARS, REPO_PATHS)
        expected = copy.deepcopy(template)
        del expected['metadata']['name']
        expected['metadata']['generateName'] = 'coact-fs-'
        expected['metadata']['labels']['coact.slac.stanford.edu/request-id'] = 'req1'
        pod = expected['spec']['template']['spec']
        job_c = job['spec']['template']['spec']['containers'][0]
        pod['containers'][0]['args'] = job_c['args']
        pod['containers'][0]['volumeMounts'] = job_c['volumeMounts']
        pod['volumes'] = job['spec']['template']['spec']['volumes']
        assert job == expected
        # the pod labels the admission policy matches are the template's, untouched
        assert job['spec']['template']['metadata'] == template['spec']['template']['metadata']

    def test_template_is_not_modified(self, template):
        before = copy.deepcopy(template)
        build_job(template, 'req1', 'coact/add_user.yaml', 'home', USER_VARS, USER_PATHS)
        assert template == before


# ---------------------------------------------------------------------------
# contract v3: per-request subPath mounts
# ---------------------------------------------------------------------------

def p(path, ro=False):
    return {'path': path, 'read_only': ro}


def mounts_of(job):
    return {m['mountPath']: m for m in job['spec']['template']['spec']['containers'][0]['volumeMounts']}


def volumes_of(job):
    return [v['name'] for v in job['spec']['template']['spec']['volumes']]


# Per facility/tag combination, the paths 'gather fs paths' lists (t5p's v3
# report, rendered on ansible-core 2.16.3 and 2.21.3) and the mounts and
# volumes the Job then gets.
HOME = p('/sdf/home/a/alice')
SCRATCH = p('/sdf/scratch/users/a/alice')
FS_CASES = {
    # add_user.yaml, tags home,sshkey,facility; facilities with empty task
    # files (lcls, ad, cds, ...) list only the three common entries
    'user-lcls': ([HOME, SCRATCH, SKEL], {}),
    'user-atlas': ([HOME, SCRATCH, SKEL, p('/sdf/data/atlas/u/alice')], {}),
    'user-fermi': ([HOME, SCRATCH, SKEL, p('/sdf/data/fermi/user/alice')], {}),
    # a mixed-case fermi user would also list /sdf/home/<user[0]>/<user> (pre-existing quirk)
    'user-fermi-dup-home': ([HOME, SCRATCH, SKEL, p('/sdf/data/fermi/user/alice'), HOME], {}),
    'user-rubin': ([HOME, SCRATCH, SKEL, p('/sdf/data/rubin/user/alice')]
                   + [p(f'/sdf/data/rubin/repo/{r}/u/alice') for r in ('main', 'dc2', 'tts', 'bts')], {}),
    # add_repo.yaml, tags coact_fs
    'repo-lcls': ([p('/sdf/data/lcls/ds/xpp/xppx12345'), p('/sdf/scratch/lcls/ds/xpp/xppx12345')], {}),
    'repo-cryoem': (REPO_PATHS, {}),
    'repo-lsstsci': ([p('/sdf/data/lsstsci/proposals/p1')], {}),
}
EXPECTED_VOLUMES = {
    'user-lcls': ['tmp', 'sdf-home', 'sdf-scratch', 'sdf-sw-scs'],
    'user-atlas': ['tmp', 'sdf-home', 'sdf-scratch', 'sdf-sw-scs', 'sdf-data-atlas'],
    'user-fermi': ['tmp', 'sdf-home', 'sdf-scratch', 'sdf-sw-scs', 'sdf-data-fermi'],
    'user-fermi-dup-home': ['tmp', 'sdf-home', 'sdf-scratch', 'sdf-sw-scs', 'sdf-data-fermi'],
    'user-rubin': ['tmp', 'sdf-home', 'sdf-scratch', 'sdf-sw-scs', 'sdf-data-rubin'],
    'repo-lcls': ['tmp', 'sdf-scratch', 'sdf-data-lcls'],
    'repo-cryoem': ['tmp', 'sdf-group-cryoem', 'sdf-data-cryoem'],
    'repo-lsstsci': ['tmp', 'sdf-data-lsstsci'],
}
CLASS_ROOTS = ['/sdf/home', '/sdf/scratch', '/sdf/group/cryoem', '/sdf/group/fermi', '/sdf/group/rubin',
               '/sdf/sw/scs', '/sdf/data/atlas', '/sdf/data/rubin', '/sdf/data/fermi', '/sdf/data/lcls',
               '/sdf/data/cryoem', '/sdf/data/lsstsci']


class TestMounts:

    def build(self, template, paths, vars=REPO_VARS):
        return build_job(template, 'req1', 'coact/add_repo.yaml', 'coact_fs', vars, paths)

    @pytest.mark.parametrize('case', sorted(FS_CASES))
    def test_per_request_mount_set(self, template, case):
        paths, _ = FS_CASES[case]
        job = self.build(template, paths)
        mounts = mounts_of(job)
        assert set(mounts) == {'/tmp'} | {e['path'] for e in paths}
        roots = fsjob.template_fs_roots(template)
        for e in paths:
            m = mounts[e['path']]
            root = roots[m['name']]
            # same absolute path, as a subPath of the class PVC
            assert root + '/' + m['subPath'] == e['path'] and m['subPath'] and not m['subPath'].startswith('/')
            assert m['readOnly'] is (e['read_only'] or m['name'] == 'sdf-sw-scs')
        assert volumes_of(job) == EXPECTED_VOLUMES[case]
        # no mount of any class root, ever
        assert not set(CLASS_ROOTS) & set(mounts)
        args = json.loads(job['spec']['template']['spec']['containers'][0]['args'][3])
        assert args['coact_fs_paths'] == [{'path': m, 'read_only': mounts[m]['readOnly']}
                                          for m in sorted({e['path'] for e in paths})]

    def test_cryoem_group_symlink_parent_is_a_subpath(self, template):
        # t5p lists /sdf/group/cryoem/g (the parent of the repo symlink), rw: a
        # subPath 'g' of sdf-group-cryoem, not the class root /sdf/group/cryoem
        m = mounts_of(self.build(template, REPO_PATHS))['/sdf/group/cryoem/g']
        assert (m['name'], m['subPath'], m['readOnly']) == ('sdf-group-cryoem', 'g', False)

    def test_user_mounts_in_detail(self, template):
        job = build_job(template, 'req1', 'coact/add_user.yaml', 'home,sshkey,facility', USER_VARS, USER_PATHS)
        assert job['spec']['template']['spec']['containers'][0]['volumeMounts'] == [
            {'name': 'tmp', 'mountPath': '/tmp'},
            {'name': 'sdf-home', 'mountPath': '/sdf/home/a/alice', 'subPath': 'a/alice', 'readOnly': False},
            {'name': 'sdf-scratch', 'mountPath': '/sdf/scratch/users/a/alice', 'subPath': 'users/a/alice',
             'readOnly': False},
            {'name': 'sdf-sw-scs', 'mountPath': '/sdf/sw/scs/user/skel', 'subPath': 'user/skel', 'readOnly': True},
        ]

    def test_read_only_volume_forces_a_read_only_mount(self, template):
        job = self.build(template, [p('/sdf/sw/scs/user/skel', ro=False)])
        assert mounts_of(job)['/sdf/sw/scs/user/skel']['readOnly'] is True

    def test_nested_entries_keep_the_outer_one(self, template):
        job = self.build(template, [p('/sdf/home/a/alice/.ssh/s3df'), p('/sdf/home/a/alice'),
                                    p('/sdf/home/a/alice/fermi-user')])
        assert [m for m in mounts_of(job) if m != '/tmp'] == ['/sdf/home/a/alice']

    @pytest.mark.parametrize('outer_ro, inner_ro, expected', [
        (True, True, True), (True, False, False), (False, True, False), (False, False, False)])
    def test_nested_read_only_only_if_both_are(self, template, outer_ro, inner_ro, expected):
        job = self.build(template, [p('/sdf/data/lcls/ds/xpp/x1', outer_ro), p('/sdf/data/lcls/ds/xpp/x1/xtc', inner_ro)])
        assert mounts_of(job)['/sdf/data/lcls/ds/xpp/x1']['readOnly'] is expected

    def test_duplicates_collapse(self, template):
        job = self.build(template, [p('/sdf/home/a/alice', True), p('/sdf/home/a/alice', False)])
        assert mounts_of(job)['/sdf/home/a/alice']['readOnly'] is False
        assert len(mounts_of(job)) == 2  # /tmp and the home

    def test_siblings_with_a_common_prefix_are_not_nested(self, template):
        job = self.build(template, [p('/sdf/home/a/al'), p('/sdf/home/a/alice')])
        assert {'/sdf/home/a/al', '/sdf/home/a/alice'} <= set(mounts_of(job))

    @pytest.mark.parametrize('root', CLASS_ROOTS)
    def test_a_class_root_is_refused(self, template, root):
        with pytest.raises(FsJobError, match='class root'):
            self.build(template, [HOME, p(root)])

    @pytest.mark.parametrize('path', ['/sdf/homeX/a/alice', '/sdf/home-old/a/alice', '/sdf/scratchy/x',
                                      '/sdf/data/lclsX/ds', '/sdf/group/cryoemX/g', '/sdf/sw/scsfoo/x',
                                      '/sdf/data/other/x', '/etc/shadow', '/sdf', '/sdf/data'])
    def test_prefix_confusion_and_unknown_trees_are_refused(self, template, path):
        with pytest.raises(FsJobError, match='under none of'):
            self.build(template, [p(path)])

    @pytest.mark.parametrize('path', ['sdf/home/a/alice', '/sdf/home/a/../../etc', '/sdf/home//a/alice',
                                      '//sdf/home/a/alice', '/sdf/home/a/alice/', '/sdf/home/./a/alice',
                                      '/sdf/home/a/al ice', '/sdf/home/a/alice\n', '/sdf/home/a/..',
                                      '/sdf/home/a/alice/.', '/', '', None, 7])
    def test_unnormalised_paths_are_refused(self, template, path):
        with pytest.raises(FsJobError, match='path'):
            self.build(template, [p(path)])

    @pytest.mark.parametrize('entry', [{'path': '/sdf/home/a/alice'}, {'path': '/sdf/home/a/alice', 'read_only': 'no'},
                                       {'path': '/sdf/home/a/alice', 'read_only': 0},
                                       {'path': '/sdf/home/a/alice', 'read_only': False, 'mode': '0777'},
                                       '/sdf/home/a/alice'])
    def test_bad_entries_are_refused(self, template, entry):
        with pytest.raises(FsJobError, match='coact_fs_paths'):
            self.build(template, [entry])

    @pytest.mark.parametrize('paths', [{'path': '/sdf/home/a/alice', 'read_only': False}, '/sdf/home/a/alice', None])
    def test_not_a_list_is_refused(self, template, paths):
        with pytest.raises(FsJobError, match='must be a list'):
            self.build(template, paths)

    def test_empty_list_builds_no_job(self, template):
        assert fsjob.plan_mounts(template, []) == []
        with pytest.raises(FsJobError, match='nothing for a filesystem Job to do'):
            self.build(template, [])

    def test_the_caller_cannot_pass_coact_fs_paths(self, template):
        with pytest.raises(ValueError, match='mount plan'):
            self.build(template, REPO_PATHS, dict(REPO_VARS, coact_fs_paths=[p('/sdf/home')]))

    def test_runner_plan_checks_against_the_template(self):
        r = FsJobRunner(template_path=TEMPLATE_PATH, namespace='coact', batch_api=Mock(), core_api=Mock(), log=Mock())
        assert [m['name'] for m in r.plan(USER_PATHS)] == ['sdf-home', 'sdf-scratch', 'sdf-sw-scs']
        with pytest.raises(FsJobError, match='class root'):
            r.plan([p('/sdf/home')])


class TestTemplateV3:

    def roots(self, template):
        return json.loads(template['metadata']['annotations'][fsjob.FS_ROOTS_ANNOTATION])

    def with_roots(self, template, roots):
        t = copy.deepcopy(template)
        t['metadata']['annotations'][fsjob.FS_ROOTS_ANNOTATION] = json.dumps(roots)
        return t

    def test_fixture_roots(self, template):
        assert sorted(fsjob.template_fs_roots(template).values()) == sorted(CLASS_ROOTS)

    @pytest.mark.parametrize('container', ['containers', 'initContainers'])
    def test_a_template_mount_of_a_catalog_volume_is_refused(self, template, container):
        t = copy.deepcopy(template)
        pod = t['spec']['template']['spec']
        c: dict = pod['containers'][0] if container == 'containers' else {'name': 'init', 'image': 'x'}
        if container == 'initContainers':
            pod['initContainers'] = [c]
        c.setdefault('volumeMounts', []).append({'name': 'sdf-home', 'mountPath': '/sdf/home'})
        with pytest.raises(FsJobError, match="mounts catalog volume 'sdf-home'"):
            fsjob.check_template(t)

    def test_a_template_subpath_mount_of_a_catalog_volume_is_refused_too(self, template):
        t = copy.deepcopy(template)
        t['spec']['template']['spec']['containers'][0]['volumeMounts'].append(
            {'name': 'sdf-home', 'mountPath': '/sdf/home/a/alice', 'subPath': 'a/alice'})
        with pytest.raises(FsJobError, match='mounts catalog volume'):
            fsjob.check_template(t)

    def test_missing_annotation(self, template):
        t = copy.deepcopy(template)
        del t['metadata']['annotations']
        with pytest.raises(FsJobError, match='no coact.slac.stanford.edu/fs-roots'):
            fsjob.check_template(t)

    @pytest.mark.parametrize('raw', ['{not json', '[]', '{}', '"x"'])
    def test_annotation_must_be_a_json_object(self, template, raw):
        t = copy.deepcopy(template)
        t['metadata']['annotations'][fsjob.FS_ROOTS_ANNOTATION] = raw
        with pytest.raises(FsJobError, match='fs-roots'):
            fsjob.check_template(t)

    def test_root_must_name_a_pvc_volume(self, template):
        roots = dict(self.roots(template), **{'tmp': '/tmp'})
        with pytest.raises(FsJobError, match="'tmp' is not a persistentVolumeClaim"):
            fsjob.check_template(self.with_roots(template, roots))
        roots = dict(self.roots(template), **{'sdf-nope': '/sdf/nope'})
        with pytest.raises(FsJobError, match="'sdf-nope' is not a persistentVolumeClaim"):
            fsjob.check_template(self.with_roots(template, roots))

    def test_every_pvc_volume_needs_a_root(self, template):
        roots = self.roots(template)
        del roots['sdf-data-atlas']
        with pytest.raises(FsJobError, match="sdf-data-atlas.*no entry"):
            fsjob.check_template(self.with_roots(template, roots))

    @pytest.mark.parametrize('bad', ['sdf/home', '/sdf/home/', '/sdf/../home', '/', ''])
    def test_roots_must_be_normalised(self, template, bad):
        with pytest.raises(FsJobError, match='fs root for sdf-home'):
            fsjob.check_template(self.with_roots(template, dict(self.roots(template), **{'sdf-home': bad})))

    @pytest.mark.parametrize('bad', ['/sdf/home/a', '/sdf/home'])
    def test_roots_must_not_overlap(self, template, bad):
        # a root inside another, or the same root twice
        with pytest.raises(FsJobError, match='overlap'):
            fsjob.check_template(self.with_roots(template, dict(self.roots(template), **{'sdf-scratch': bad})))

    @pytest.mark.parametrize('label', sorted(fsjob.POD_LABELS))
    def test_pod_template_needs_the_admission_labels(self, template, label):
        t = copy.deepcopy(template)
        del t['spec']['template']['metadata']['labels'][label]
        with pytest.raises(FsJobError, match=label):
            fsjob.check_template(t)

    def test_extravars_cannot_change_labels(self, template):
        # labels come from the template and the validated request id only
        job = build_job(template, 'req1', 'coact/add_user.yaml', 'home', USER_VARS, USER_PATHS)
        assert job['spec']['template']['metadata']['labels'] == template['spec']['template']['metadata']['labels']
        with pytest.raises(ValueError, match='unexpected extravar'):
            build_job(template, 'req1', 'coact/add_user.yaml', 'home', dict(USER_VARS, labels={'x': 'y'}), USER_PATHS)


# ---------------------------------------------------------------------------
# running it
# ---------------------------------------------------------------------------

def job_status(*conditions):
    return SimpleNamespace(status=SimpleNamespace(
        conditions=[SimpleNamespace(type=t, status=s) for t, s in conditions]))


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, s):
        self.now += s


def make_runner(statuses, log_text='TASK [x] ok\nPLAY RECAP ok=3 failed=0', timeout=600):
    batch, core = Mock(), Mock()
    batch.create_namespaced_job.return_value = SimpleNamespace(metadata=SimpleNamespace(name='coact-fs-abcde'))
    batch.read_namespaced_job.side_effect = statuses
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[
        SimpleNamespace(metadata=SimpleNamespace(name='coact-fs-abcde-old', creation_timestamp='2026-11-19T10:00:00Z')),
        SimpleNamespace(metadata=SimpleNamespace(name='coact-fs-abcde-new', creation_timestamp='2026-11-19T10:01:00Z')),
    ])
    core.read_namespaced_pod_log.return_value = log_text
    clock = FakeClock()
    r = FsJobRunner(template_path=TEMPLATE_PATH, namespace='coact', timeout=timeout, poll_interval=5,
                    batch_api=batch, core_api=core, sleep=clock.sleep, clock=clock, log=Mock())
    return r, batch, core


class TestRun:

    def test_success(self):
        r, batch, core = make_runner([job_status(), job_status(('Complete', 'True'))])
        assert r.run('req1', 'coact/add_user.yaml', 'home', USER_VARS, USER_PATHS) == 'coact-fs-abcde'
        kw = batch.create_namespaced_job.call_args.kwargs
        assert kw['namespace'] == 'coact'
        assert kw['body']['metadata']['generateName'] == 'coact-fs-'
        assert batch.read_namespaced_job.call_count == 2
        core.list_namespaced_pod.assert_called_with(namespace='coact', label_selector='job-name=coact-fs-abcde')
        # the newest pod's log
        assert core.read_namespaced_pod_log.call_args.kwargs['name'] == 'coact-fs-abcde-new'
        batch.delete_namespaced_job.assert_not_called()  # left for ttlSecondsAfterFinished

    def test_failure_raises_with_last_log_line(self):
        r, batch, _ = make_runner([job_status(('Failed', 'True'))],
                                  log_text='TASK [guard]\nfatal: /sdf/home is xfs, not wekafs\n')
        with pytest.raises(FsJobFailed, match='fatal: /sdf/home is xfs'):
            r.run('req1', 'coact/add_user.yaml', 'home', USER_VARS, USER_PATHS)
        batch.delete_namespaced_job.assert_not_called()

    def test_timeout_deletes_the_job_and_raises(self):
        r, batch, _ = make_runner([job_status()] * 1000, timeout=30)
        with pytest.raises(FsJobFailed, match='did not finish in 30s'):
            r.run('req1', 'coact/add_user.yaml', 'home', USER_VARS, USER_PATHS)
        batch.delete_namespaced_job.assert_called_once_with(name='coact-fs-abcde', namespace='coact',
                                                            propagation_policy='Background')
        assert batch.read_namespaced_job.call_count == 7  # t=0,5,...,30

    def test_transient_read_errors_keep_polling(self):
        r, _, _ = make_runner([RuntimeError('503'), job_status(('Complete', 'True'))])
        assert r.run('req1', 'coact/add_user.yaml', 'home', USER_VARS, USER_PATHS) == 'coact-fs-abcde'

    def test_false_conditions_are_not_outcomes(self):
        r, _, _ = make_runner([job_status(('Failed', 'False')), job_status(('Complete', 'True'))])
        assert r.run('req1', 'coact/add_user.yaml', 'home', USER_VARS, USER_PATHS) == 'coact-fs-abcde'

    def test_create_error(self):
        r, batch, _ = make_runner([])
        batch.create_namespaced_job.side_effect = RuntimeError('forbidden')
        with pytest.raises(FsJobError, match='could not create.*forbidden'):
            r.run('req1', 'coact/add_user.yaml', 'home', USER_VARS, USER_PATHS)

    def test_invalid_extravars_create_nothing(self):
        r, batch, _ = make_runner([])
        with pytest.raises(ValueError):
            r.run('req1', 'coact/add_user.yaml', 'home', dict(USER_VARS, ldap_user_uidNumber='0'), USER_PATHS)
        batch.create_namespaced_job.assert_not_called()

    def test_log_tail_without_pods(self):
        r, _, core = make_runner([])
        core.list_namespaced_pod.return_value = SimpleNamespace(items=[])
        assert r.log_tail('coact-fs-abcde') == '(no pod)'

    def test_log_tail_error_is_reported_not_raised(self):
        r, _, core = make_runner([])
        core.read_namespaced_pod_log.side_effect = RuntimeError('pods/log forbidden')
        assert 'pods/log forbidden' in r.log_tail('coact-fs-abcde')

    def test_timeout_and_template_from_env(self, monkeypatch):
        monkeypatch.setenv('COACTD_FS_JOB_TIMEOUT', '42')
        monkeypatch.setenv('COACTD_FS_JOB_TEMPLATE', '/etc/x.yaml')
        r = FsJobRunner(namespace='coact')
        assert r.timeout == 42 and r.template_path == '/etc/x.yaml'

    def test_defaults(self, monkeypatch):
        monkeypatch.delenv('COACTD_FS_JOB_TIMEOUT', raising=False)
        monkeypatch.delenv('COACTD_FS_JOB_TEMPLATE', raising=False)
        r = FsJobRunner(namespace='coact')
        assert r.timeout == 600 and r.template_path == '/etc/coact/fs-job-template.yaml'

    def test_namespace_from_service_account(self, monkeypatch, tmp_path):
        ns = tmp_path / 'namespace'
        ns.write_text('coact-dev\n')
        monkeypatch.setattr(fsjob, 'NAMESPACE_FILE', str(ns))
        monkeypatch.setattr(fsjob.read_namespace, '__defaults__', (str(ns),))
        assert FsJobRunner().namespace == 'coact-dev'


# ---------------------------------------------------------------------------
# fixed facility ids (COACTD_FACILITY_IDS) and the per-request ids
# ---------------------------------------------------------------------------

IDS_PATH = str(Path(__file__).parent / 'fixtures' / 'facility-ids.yaml')


def good_ids():
    return yaml.safe_load(Path(IDS_PATH).read_text())


class TestFacilityIds:

    def test_loads_the_fixture(self):
        ids = fsjob.load_facility_ids(IDS_PATH)
        assert ids['lcls'] == {'lcls_psdatmgr_uid': 10001, 'lcls_ps_data_gid': 1010,
                               'lcls_instr_gids': {'xpp': 1100, 'cxi': 1101, 'mfx': 1102}}
        assert ids['rubin'] == {'rubin_users_gid': 4085}

    def test_string_ints_are_normalised(self):
        ids = good_ids()
        ids['fermi']['fermi_glast_pipeline_gid'] = '1030'
        assert fsjob.check_facility_ids(ids)['fermi']['fermi_glast_pipeline_gid'] == 1030

    def test_small_gids_are_allowed(self):
        ids = good_ids()
        ids['rubin']['rubin_users_gid'] = 0
        ids['lcls']['lcls_instr_gids']['xpp'] = 42
        out = fsjob.check_facility_ids(ids)
        assert out['rubin']['rubin_users_gid'] == 0 and out['lcls']['lcls_instr_gids']['xpp'] == 42

    def test_missing_file(self, tmp_path):
        with pytest.raises(fsjob.FacilityIdsError, match='cannot read'):
            fsjob.load_facility_ids(str(tmp_path / 'nope.yaml'))

    def test_bad_yaml(self, tmp_path):
        p = tmp_path / 'ids.yaml'
        p.write_text('lcls: [unclosed\n')
        with pytest.raises(fsjob.FacilityIdsError, match='cannot read'):
            fsjob.load_facility_ids(str(p))

    @pytest.mark.parametrize('change, match', [
        (lambda i: i.pop('rubin'), 'no ids for rubin'),
        (lambda i: i['cryoem'].pop('cryoem_cryo_daq_uid'), r'cryoem\.cryoem_cryo_daq_uid is missing'),
        (lambda i: i['lcls'].update(lcls_psdatmgr_uid='psdatmgr'), 'lcls.lcls_psdatmgr_uid'),
        (lambda i: i['lcls'].update(lcls_psdatmgr_uid=0), 'must be an integer >= 1'),
        (lambda i: i['cryoem'].update(cryoem_cryo_data_gid=-1), 'must be an integer >= 0'),
        (lambda i: i['fermi'].update(fermi_glast_pipeline_gid=True), 'not a uid/gid'),
        (lambda i: i['fermi'].update(fermi_glast_pipeline_gid=None), 'not a uid/gid'),
        (lambda i: i['rubin'].update(rubin_users_gid=4085.5), 'must be an integer'),
        (lambda i: i['lcls'].pop('lcls_instr_gids'), 'non-empty mapping'),
        (lambda i: i['lcls'].update(lcls_instr_gids={}), 'non-empty mapping'),
        (lambda i: i['lcls']['lcls_instr_gids'].update(xp=1), 'not a 3-character instrument'),
        (lambda i: i['lcls']['lcls_instr_gids'].update(XPP=1), 'not a 3-character instrument'),
        (lambda i: i['lcls']['lcls_instr_gids'].update(rix='rix'), r'lcls_instr_gids\.rix'),
        (lambda i: i.update(atlas={}), 'unknown facilities: atlas'),
        (lambda i: i['rubin'].update(rubin_user_gid=1), 'unknown keys: rubin_user_gid'),
    ], ids=['missing-facility', 'missing-key', 'non-int', 'uid-zero', 'negative-gid', 'bool', 'null', 'float',
            'no-instr', 'empty-instr', 'short-instr', 'upper-instr', 'non-int-instr', 'unknown-facility',
            'typo-key'])
    def test_bad_ids_file(self, change, match):
        ids = good_ids()
        change(ids)
        with pytest.raises(fsjob.FacilityIdsError, match=match):
            fsjob.check_facility_ids(ids)

    def test_not_a_mapping(self):
        with pytest.raises(fsjob.FacilityIdsError, match='mapping'):
            fsjob.check_facility_ids(['lcls'])


class TestFacilityExtravars:

    @pytest.fixture
    def ids(self):
        return fsjob.load_facility_ids(IDS_PATH)

    def test_lcls_repo_gets_scalars_and_instrument(self, ids):
        assert fsjob.facility_extravars(ids, 'lcls', 'xppx12345') == {
            'lcls_psdatmgr_uid': 10001, 'lcls_ps_data_gid': 1010, 'lcls_instr_gid': 1100}

    def test_lcls_facility_name_and_repo_case(self, ids):
        assert fsjob.facility_extravars(ids, 'LCLS', 'CXIx1')['lcls_instr_gid'] == 1101

    def test_lcls_user_gets_scalars_only(self, ids):
        assert fsjob.facility_extravars(ids, 'lcls') == {'lcls_psdatmgr_uid': 10001, 'lcls_ps_data_gid': 1010}

    @pytest.mark.parametrize('repo', ['default', 'data', 'ps-data', 'ps-xpp'])
    def test_lcls_repos_without_experiment_dirs_need_no_instrument(self, ids, repo):
        assert fsjob.facility_extravars(ids, 'lcls', repo) == {'lcls_psdatmgr_uid': 10001, 'lcls_ps_data_gid': 1010}

    def test_lcls_missing_instrument(self, ids):
        with pytest.raises(fsjob.FacilityIdsError, match=r"no gid for LCLS instrument 'rix' \(repo rixx1\)"):
            fsjob.facility_extravars(ids, 'lcls', 'rixx1')

    @pytest.mark.parametrize('facility, expected', [
        ('cryoem', {'cryoem_cryo_daq_uid': 10002, 'cryoem_cryo_data_gid': 1020}),
        ('fermi', {'fermi_glast_pipeline_gid': 1030}),
        ('rubin', {'rubin_users_gid': 4085}),
        ('atlas', {}), ('lsstsci', {}), ('suncat', {}),
    ])
    def test_other_facilities(self, ids, facility, expected):
        assert fsjob.facility_extravars(ids, facility, 'somerepo') == expected

    def test_injected_ids_pass_job_validation(self, ids):
        v = validate_extravars(dict(REPO_VARS, facility='lcls', repo='xppx12345', gidNumber=None, groupName='',
                                    **fsjob.facility_extravars(ids, 'lcls', 'xppx12345'), lcls_repo_gid='2345'))
        assert v['lcls_repo_gid'] == 2345 and v['lcls_instr_gid'] == 1100


class TestIdBounds:

    @pytest.mark.parametrize('key', ['lcls_psdatmgr_uid', 'cryoem_cryo_daq_uid', 'repo_principal_uidNumber'])
    def test_uids_at_least_one(self, key):
        assert validate_extravars({key: '1'})[key] == 1
        with pytest.raises(ValueError, match='>= 1'):
            validate_extravars({key: 0})

    @pytest.mark.parametrize('key', ['lcls_ps_data_gid', 'lcls_instr_gid', 'lcls_repo_gid', 'cryoem_cryo_data_gid',
                                     'fermi_glast_pipeline_gid', 'rubin_users_gid'])
    def test_gids_at_least_zero(self, key):
        assert validate_extravars({key: '0'})[key] == 0
        with pytest.raises(ValueError, match='>= 0'):
            validate_extravars({key: -1})
        with pytest.raises(ValueError, match='not a uid/gid'):
            validate_extravars({key: 'ps-data'})

    def test_user_ids_still_at_least_1000(self):
        with pytest.raises(ValueError, match='>= 1000'):
            validate_extravars(dict(USER_VARS, ldap_user_uidNumber='999'))
