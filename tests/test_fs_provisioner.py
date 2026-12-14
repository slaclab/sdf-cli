"""
Which playbook runs happen in-process and which become a coact-fs-provision
Job, for UserAccount and NewRepo, in both COACTD_FS_PROVISIONER modes.
ansible_runner and the Kubernetes API are mocked; nothing runs a playbook.
"""

import json
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml

sys.modules.setdefault('ansible_runner', Mock())

from modules import coactd  # noqa: E402
from modules.coactd import RepoRegistration, UserRegistration  # noqa: E402
from modules.fsjob import FsJobFailed, FsJobRunner  # noqa: E402

TEMPLATE_PATH = str(Path(__file__).parent / 'fixtures' / 'fs-job-template.yaml')

LDAP_FACTS = {
    'ldap_user_default_shell': '/bin/bash',
    'ldap_user_homedir': '/sdf/home/a/alice',
    'ldap_user_uidNumber': '12345',
    'ldap_user_gidNumber': '1126',
    'ldap_user_gecos': 'Alice Example',
}

# what add_repo.yaml's 'gather repo fs ids' task sets (strings on ansible-core 2.16)
REPO_FS_FACTS = {'lcls_repo_gid': '2345', 'repo_principal_uidNumber': '12345'}


def repo_fs_event(event='runner_on_ok', res=None):
    """An ansible-runner event for add_repo.yaml's 'gather repo fs ids' task.

    runner_on_skipped carries no 'res' (ansible-runner's awx_display callback).
    """
    data = {'play': 'Create a facility repo', 'task': 'gather repo fs ids'}
    if event != 'runner_on_skipped':
        data['res'] = {'ansible_facts': REPO_FS_FACTS} if res is None else res
    return {'event': event, 'event_data': data}


# what 'gather fs paths' sets (add_user.yaml tags [ldap, coact_identity];
# add_repo.yaml tags coact_identity)
FS_PATHS = [
    {'path': '/sdf/home/a/alice', 'read_only': False},
    {'path': '/sdf/scratch/users/a/alice', 'read_only': False},
    {'path': '/sdf/sw/scs/user/skel', 'read_only': True},
]


def fs_paths_event(event='runner_on_ok', paths=None, play='Create user'):
    data = {'play': play, 'task': 'gather fs paths'}
    if event != 'runner_on_skipped':
        data['res'] = {'ansible_facts': {'coact_fs_paths': FS_PATHS if paths is None else paths}}
    return {'event': event, 'event_data': data}


# tests/fixtures/facility-ids.yaml, as the Job gets it
LCLS_IDS = {'lcls_psdatmgr_uid': 10001, 'lcls_ps_data_gid': 1010}


@pytest.fixture
def ansible_run(monkeypatch):
    for var in ('COACT_ANSIBLE_RUNNER_PATH', 'COACT_ANSIBLE_ARTIFACT_DIR', 'COACT_ANSIBLE_ROTATE_ARTIFACTS',
                'COACTD_LDAP_PASSWORD_FILE', 'COACTD_LDAP_PRINCIPAL'):
        monkeypatch.delenv(var, raising=False)
    run = Mock()
    run.return_value.rc = 0
    run.return_value.events = [
        {'event_data': {'play': 'Create user', 'task': 'gather user ldap facts',
                        'res': {'ansible_facts': LDAP_FACTS}}},
        repo_fs_event(),
        fs_paths_event(),
    ]
    monkeypatch.setattr(coactd.ansible_runner, 'run', run)
    return run


def calls(run):
    """(playbook, tags, extravars) of every in-process run."""
    return [(c.kwargs['playbook'], c.kwargs['tags'], c.kwargs['extravars']) for c in run.call_args_list]


def handler(cls, **kwargs):
    r = cls(username='sdf-bot', client_name='test', password='pw', **kwargs)
    r.logger = Mock()
    r.back_channel = Mock()
    r.ident = '6553f0c2a1b2c3d4e5f60718'
    return r


# ---------------------------------------------------------------------------
# UserAccount
# ---------------------------------------------------------------------------

class TestNewUser:

    def test_local_runs_every_step_in_process_and_no_sssd(self, ansible_run):
        r = handler(UserRegistration)
        r.fs_jobs = Mock(side_effect=AssertionError('local mode must not create Jobs'))
        assert r.do_new_user('alice', 'alice@slac.stanford.edu', 'lcls') is True
        assert [(p, t) for p, t, _ in calls(ansible_run)] == [
            ('coact/add_user.yaml', 'ldap'), ('coact/add_user.yaml', 'shell'), ('coact/add_user.yaml', 'home'),
            ('coact/add_user.yaml', 'sshkey'), ('coact/add_user.yaml', 'facility'),
        ]
        for _, _, extravars in calls(ansible_run):
            assert 'coact_become' not in extravars  # bare metal stays root, as today

    def test_k8s_job_identity_in_process_fs_in_one_job(self, ansible_run, monkeypatch):
        monkeypatch.setenv('COACTD_LDAP_PASSWORD_FILE', '/run/coact-ldap/password')
        monkeypatch.setenv('COACTD_LDAP_PRINCIPAL', 'coact@SDF.SLAC.STANFORD.EDU')
        r = handler(UserRegistration, fs_provisioner='k8s-job')
        r.fs_job_runner = Mock()
        assert r.do_new_user('alice', 'alice@slac.stanford.edu', 'lcls') is True

        assert [(p, t) for p, t, _ in calls(ansible_run)] == [
            ('coact/add_user.yaml', 'ldap'), ('coact/add_user.yaml', 'shell')]
        for _, _, extravars in calls(ansible_run):
            assert extravars['coact_become'] is False
            assert extravars['ldap_password_file'] == '/run/coact-ldap/password'
            assert extravars['ldap_principal'] == 'coact@SDF.SLAC.STANFORD.EDU'

        r.fs_job_runner.run.assert_called_once()
        req_id, playbook, tags, extravars, fs_paths = r.fs_job_runner.run.call_args.args
        assert (req_id, playbook, tags) == ('6553f0c2a1b2c3d4e5f60718', 'coact/add_user.yaml', 'home,facility,sshkey')
        assert fs_paths == FS_PATHS
        r.fs_job_runner.plan.assert_called_once_with(FS_PATHS)  # checked right after the ldap run
        # the fixed lcls ids, but no instrument gid: a user has no repo
        assert extravars == dict(LDAP_FACTS, **LCLS_IDS, user='alice', user_facility='lcls', force_copy_skel=False)
        # the root Job never gets the password file, the principal or become settings
        assert not {'ldap_password_file', 'ldap_principal', 'coact_become'} & set(extravars)

        mutations = [c.args[0] for c in r.back_channel.execute.call_args_list]
        assert UserRegistration.USER_STORAGE_GQL in mutations
        assert UserRegistration.REPO_ADD_USER_GQL in mutations

    def test_k8s_job_failure_stops_before_the_default_repo(self, ansible_run):
        r = handler(UserRegistration, fs_provisioner='k8s-job')
        r.fs_job_runner = Mock()
        r.fs_job_runner.run.side_effect = FsJobFailed('filesystem Job coact-fs-x failed: fatal')
        with pytest.raises(FsJobFailed):
            r.do_new_user('alice', 'alice@slac.stanford.edu', 'lcls')
        mutations = [c.args[0] for c in r.back_channel.execute.call_args_list]
        assert UserRegistration.REPO_ADD_USER_GQL not in mutations
        assert UserRegistration.USER_STORAGE_GQL not in mutations

    def test_k8s_job_failure_marks_the_request_incomplete(self, ansible_run):
        r = handler(UserRegistration, fs_provisioner='k8s-job')
        r.fs_job_runner = Mock()
        r.fs_job_runner.run.side_effect = FsJobFailed('nope')
        r.markCompleteRequest, r.markIncompleteRequest = Mock(), Mock()
        req = {'Id': 'req1', 'reqtype': 'UserAccount', 'approvalstatus': 'Approved',
               'preferredUserName': 'alice', 'facilityname': 'lcls', 'eppn': 'alice@slac.stanford.edu'}
        r.process('req1', 'update', 'UserAccount', 'Approved', req)
        r.markIncompleteRequest.assert_called_once()
        assert 'nope' in r.markIncompleteRequest.call_args.args[1]
        r.markCompleteRequest.assert_not_called()

    @pytest.mark.parametrize('mode', ['local', 'k8s-job'])
    def test_dry_run_creates_no_job(self, ansible_run, mode):
        r = handler(UserRegistration, fs_provisioner=mode, dry_run=True)
        r.fs_job_runner = Mock()
        assert r.do_new_user('alice', 'alice@slac.stanford.edu', 'lcls') is True
        ansible_run.assert_not_called()
        r.fs_job_runner.run.assert_not_called()
        r.back_channel.execute.assert_not_called()

    def test_run_fs_playbook_dry_run_creates_no_job(self, ansible_run):
        r = handler(UserRegistration, fs_provisioner='k8s-job', dry_run=True)
        r.fs_job_runner = Mock()
        r.run_fs_playbook('coact/add_user.yaml', tags='home', user='alice')
        r.fs_job_runner.run.assert_not_called()

    def test_change_shell_stays_in_process(self, ansible_run):
        r = handler(UserRegistration, fs_provisioner='k8s-job')
        r.fs_job_runner = Mock()
        assert r.do_change_shell('alice', '/bin/zsh') is True
        assert calls(ansible_run) == [('set_user_shell.yaml', 'all',
                                       {'user': 'alice', 'user_login_shell': '/bin/zsh', 'coact_become': False})]
        r.fs_job_runner.run.assert_not_called()


# ---------------------------------------------------------------------------
# NewRepo
# ---------------------------------------------------------------------------

class TestNewRepo:

    def repo_handler(self, mode):
        r = handler(RepoRegistration, fs_provisioner=mode)
        r.back_channel.execute.side_effect = [
            {'repo': None},
            {'repoUpsert': {'Id': 'repo-1'}},
            {'repoUpsertFeature': {'Id': 'f1'}},
        ]
        r.fs_job_runner = Mock()
        return r

    def test_local_one_run_all_tags(self, ansible_run):
        r = self.repo_handler('local')
        assert r.do_new_repo(repo='xppx12345', facility='lcls', principal='alice') is True
        assert [(p, t) for p, t, _ in calls(ansible_run)] == [('coact/add_repo.yaml', 'all')]
        r.fs_job_runner.run.assert_not_called()

    def test_k8s_job_identity_then_fs_job(self, ansible_run):
        r = self.repo_handler('k8s-job')
        assert r.do_new_repo(repo='xppx12345', facility='lcls', principal='alice') is True
        assert [(p, t) for p, t, _ in calls(ansible_run)] == [('coact/add_repo.yaml', 'coact_identity')]
        assert calls(ansible_run)[0][2]['coact_become'] is False
        _, playbook, tags, extravars, fs_paths = r.fs_job_runner.run.call_args.args
        assert (playbook, tags) == ('coact/add_repo.yaml', 'coact_fs')
        assert fs_paths == FS_PATHS
        assert extravars == {'facility': 'lcls', 'repo': 'xppx12345', 'repo_principal': 'alice',
                             'repo_users': ['alice'], 'gidNumber': None, 'groupName': '',
                             **LCLS_IDS, 'lcls_instr_gid': 1100, 'lcls_repo_gid': '2345'}

    def test_k8s_job_extravars_pass_validation(self, ansible_run):
        # What do_new_repo hands the Job must survive fsjob's validation as is.
        r = self.repo_handler('k8s-job')
        r.fs_job_runner = FsJobRunner(template_path=TEMPLATE_PATH, namespace='coact', batch_api=Mock(),
                                      core_api=Mock(), log=Mock())
        r.fs_job_runner.run = Mock(wraps=lambda *a: r.fs_job_runner.render(*a))
        r.do_new_repo(repo='xppx12345', facility='lcls', principal='alice')
        r.fs_job_runner.run.assert_called_once()


    def test_lsstsci_gets_the_principal_uid_only(self, ansible_run):
        r = self.repo_handler('k8s-job')
        r.grouper_password_file = '/run/grouper/password'
        r.extract_grouper_values = Mock(return_value=('54321', 'sdf-lsstsci-p1'))
        r.back_channel.execute.side_effect = [{'repo': None}, {'repoUpsert': {'Id': 'repo-1'}},
                                              {'repoUpsertFeature': {'Id': 'f1'}}, {'repoUpsertFeature': {'Id': 'f2'}}]
        r.do_new_repo(repo='p1', facility='lsstsci', principal='alice')
        extravars = r.fs_job_runner.run.call_args.args[3]
        assert extravars['repo_principal_uidNumber'] == '12345'
        assert 'lcls_repo_gid' not in extravars  # only this facility's key

    @pytest.mark.parametrize('facility, repo, expected', [
        ('cryoem', 'ct-test', {}), ('fermi', 'r', {}), ('rubin', 'r', {}),
    ])
    def test_other_facilities_need_no_per_request_ids(self, facility, repo, expected):
        r = handler(RepoRegistration, fs_provisioner='k8s-job')
        runner = Mock(events=[repo_fs_event()])
        assert r.repo_fs_ids(runner, facility, repo) == expected

    @pytest.mark.parametrize('facility, key', [('lcls', 'lcls_repo_gid'), ('lsstsci', 'repo_principal_uidNumber')])
    def test_task_missing_from_events_fails_clearly(self, facility, key):
        r = handler(RepoRegistration, fs_provisioner='k8s-job')
        # only the task-start event: the task never reported a result (or the play is named differently)
        runner = Mock(events=[{'event': 'playbook_on_task_start',
                               'event_data': {'play': 'Create a facility repo', 'task': 'gather repo fs ids'}}])
        with pytest.raises(RuntimeError, match=f"did not run.*without {key}"):
            r.repo_fs_ids(runner, facility, 'xppx12345')

    @pytest.mark.parametrize('facility, key', [('lcls', 'lcls_repo_gid'), ('lsstsci', 'repo_principal_uidNumber')])
    def test_task_ran_without_the_key_fails_clearly(self, facility, key):
        r = handler(RepoRegistration, fs_provisioner='k8s-job')
        runner = Mock(events=[repo_fs_event(res={'ansible_facts': {'something_else': '1'}, 'changed': False})])
        with pytest.raises(RuntimeError, match=f"did not set {key}"):
            r.repo_fs_ids(runner, facility, 'xppx12345')

    @pytest.mark.parametrize('facility, repo', [('lcls', 'data'), ('lcls', 'ps-data'), ('lcls', 'default'),
                                                ('lsstsci', 'data'), ('lsstsci', 'default')])
    def test_skipped_task_needs_no_ids(self, facility, repo):
        r = handler(RepoRegistration, fs_provisioner='k8s-job')
        assert r.repo_fs_ids(Mock(events=[repo_fs_event('runner_on_skipped')]), facility, repo) == {}

    def test_skipped_flag_in_res_needs_no_ids(self):
        # however the skip is reported: an ok-style event whose res says skipped, with no ansible_facts
        r = handler(RepoRegistration, fs_provisioner='k8s-job')
        runner = Mock(events=[repo_fs_event(res={'skipped': True, 'skip_reason': 'Conditional result was False'})])
        assert r.repo_fs_ids(runner, 'lcls', 'data') == {}

    def test_skipped_lcls_data_repo_creates_the_job_without_repo_gid(self, ansible_run):
        ansible_run.return_value.events = [repo_fs_event('runner_on_skipped'), fs_paths_event()]
        r = self.repo_handler('k8s-job')
        assert r.do_new_repo(repo='data', facility='lcls', principal='alice') is True
        extravars = r.fs_job_runner.run.call_args.args[3]
        assert 'lcls_repo_gid' not in extravars

    def test_216_string_id_becomes_an_int_in_the_job(self, ansible_run):
        # ansible-core 2.16 set_fact gives '4321'; 2.21 gives 4321.  Either way the Job gets the int.
        ansible_run.return_value.events = [repo_fs_event(res={'ansible_facts': {'lcls_repo_gid': '4321'}}),
                                           fs_paths_event()]
        r = self.repo_handler('k8s-job')
        r.fs_job_runner = FsJobRunner(template_path=TEMPLATE_PATH, namespace='coact', batch_api=Mock(),
                                      core_api=Mock(), log=Mock())
        rendered = []
        r.fs_job_runner.run = Mock(side_effect=lambda *a: rendered.append(r.fs_job_runner.render(*a)))
        r.do_new_repo(repo='xppx12345', facility='lcls', principal='alice')
        (job,) = rendered
        assert json.loads(job['spec']['template']['spec']['containers'][0]['args'][3])['lcls_repo_gid'] == 4321

    @pytest.mark.parametrize('value', ['4321', 4321])
    def test_216_and_221_values_validate_to_the_same_int(self, value):
        from modules import fsjob
        assert fsjob._id('lcls_repo_gid', value, minimum=0) == 4321
        assert fsjob.validate_extravars({'lcls_repo_gid': value}) == {'lcls_repo_gid': 4321}

    def test_dry_run_runner_has_no_ids(self):
        assert handler(RepoRegistration, fs_provisioner='k8s-job').repo_fs_ids(None, 'lcls', 'xppx1') == {}

    def test_unknown_lcls_instrument_fails_before_anything_runs(self, ansible_run):
        r = self.repo_handler('k8s-job')
        with pytest.raises(coactd.FacilityIdsError, match="instrument 'zzz'"):
            r.do_new_repo(repo='zzzx12345', facility='lcls', principal='alice')
        ansible_run.assert_not_called()
        r.fs_job_runner.run.assert_not_called()

    def test_unknown_lcls_instrument_marks_the_request_incomplete(self, ansible_run):
        r = self.repo_handler('k8s-job')
        r.markCompleteRequest, r.markIncompleteRequest = Mock(), Mock()
        req = {'Id': 'req1', 'reqtype': 'NewRepo', 'approvalstatus': 'Approved', 'reponame': 'zzzx12345',
               'facilityname': 'lcls', 'principal': 'alice'}
        r.process('req1', 'update', 'NewRepo', 'Approved', req)
        r.markIncompleteRequest.assert_called_once()
        note = r.markIncompleteRequest.call_args.args[1]
        assert "no gid for LCLS instrument 'zzz'" in note and 'coact-facility-ids' in note
        r.markCompleteRequest.assert_not_called()


# ---------------------------------------------------------------------------
# the request's coact_fs_paths
# ---------------------------------------------------------------------------

def real_runner():
    return FsJobRunner(template_path=TEMPLATE_PATH, namespace='coact', batch_api=Mock(), core_api=Mock(), log=Mock())


class TestRequestFsPaths:

    def r(self):
        r = handler(UserRegistration, fs_provisioner='k8s-job')
        r.fs_job_runner = real_runner()
        return r

    def test_one_ok_event(self):
        assert self.r().request_fs_paths(Mock(events=[fs_paths_event()]), 'x') == FS_PATHS

    def test_found_by_task_name_in_any_play(self):
        runner = Mock(events=[fs_paths_event(play='Create a facility repo')])
        assert self.r().request_fs_paths(runner, 'x') == FS_PATHS

    def test_empty_list_is_valid(self):
        assert self.r().request_fs_paths(Mock(events=[fs_paths_event(paths=[])]), 'x') == []

    def test_dry_run(self):
        assert self.r().request_fs_paths(None, 'x') is None

    @pytest.mark.parametrize('events, match', [
        ([], 'reported 0 ok results'),
        ([{'event': 'playbook_on_task_start', 'event_data': {'task': 'gather fs paths'}}], 'reported 0 ok results'),
        ([fs_paths_event(), fs_paths_event()], 'reported 2 ok results'),
        ([fs_paths_event('runner_on_skipped')], 'did not succeed.*runner_on_skipped'),
        ([{'event': 'runner_on_ok', 'event_data': {'task': 'gather fs paths', 'res': {'skipped': True}}}],
         'did not succeed'),
        ([fs_paths_event(), fs_paths_event('runner_on_skipped')], 'did not succeed'),
        ([fs_paths_event('runner_on_failed')], 'did not succeed.*runner_on_failed'),
        ([{'event': 'runner_on_ok', 'event_data': {'task': 'gather fs paths', 'res': {'ansible_facts': {}}}}],
         'did not set coact_fs_paths'),
    ], ids=['none', 'start-only', 'two-oks', 'skipped', 'skipped-in-res', 'ok-and-skip', 'failed', 'no-fact'])
    def test_anything_but_exactly_one_ok_fails(self, events, match):
        with pytest.raises(RuntimeError, match=match):
            self.r().request_fs_paths(Mock(events=events), 'new user alice at lcls')

    @pytest.mark.parametrize('paths, match', [
        ([{'path': '/sdf/home', 'read_only': False}], 'class root'),
        ([{'path': '/sdf/homeX/a/alice', 'read_only': False}], 'under none of'),
        ([{'path': '/sdf/home/a/../b', 'read_only': False}], 'normalised'),
        ([{'path': '/sdf/home/a/alice', 'read_only': 'False'}], 'boolean'),
        ('[{"path": "/sdf/home/a/alice"}]', 'must be a list'),
    ])
    def test_bad_paths_fail_at_once(self, paths, match):
        with pytest.raises(RuntimeError, match=f'bad coact_fs_paths.*{match}'):
            self.r().request_fs_paths(Mock(events=[fs_paths_event(paths=paths)]), 'x')

    def test_bad_paths_stop_the_user_before_coact_is_written(self, ansible_run):
        ansible_run.return_value.events[-1] = fs_paths_event(paths=[{'path': '/sdf/home', 'read_only': False}])
        r = self.r()
        r.fs_job_runner.run = Mock()
        with pytest.raises(RuntimeError, match='class root'):
            r.do_new_user('alice', 'alice@slac.stanford.edu', 'lcls')
        r.back_channel.execute.assert_not_called()
        r.fs_job_runner.run.assert_not_called()
        # only the ldap run happened
        assert [t for _, t, _ in calls(ansible_run)] == ['ldap']

    def test_missing_task_marks_the_user_request_incomplete(self, ansible_run):
        ansible_run.return_value.events = ansible_run.return_value.events[:1]  # ldap facts only
        r = self.r()
        r.markCompleteRequest, r.markIncompleteRequest = Mock(), Mock()
        req = {'Id': 'req1', 'reqtype': 'UserAccount', 'approvalstatus': 'Approved',
               'preferredUserName': 'alice', 'facilityname': 'lcls', 'eppn': 'alice@slac.stanford.edu'}
        r.process('req1', 'update', 'UserAccount', 'Approved', req)
        r.markIncompleteRequest.assert_called_once()
        assert "'gather fs paths' reported 0 ok results" in r.markIncompleteRequest.call_args.args[1]
        r.markCompleteRequest.assert_not_called()

    def test_skip_marks_the_repo_request_incomplete(self, ansible_run):
        ansible_run.return_value.events = [repo_fs_event(), fs_paths_event('runner_on_skipped')]
        r = handler(RepoRegistration, fs_provisioner='k8s-job')
        r.fs_job_runner = Mock()
        r.back_channel.execute.side_effect = [{'repo': None}]
        r.markCompleteRequest, r.markIncompleteRequest = Mock(), Mock()
        req = {'Id': 'req1', 'reqtype': 'NewRepo', 'approvalstatus': 'Approved', 'reponame': 'xppx12345',
               'facilityname': 'lcls', 'principal': 'alice'}
        r.process('req1', 'update', 'NewRepo', 'Approved', req)
        r.markIncompleteRequest.assert_called_once()
        assert "'gather fs paths' did not succeed" in r.markIncompleteRequest.call_args.args[1]
        r.fs_job_runner.run.assert_not_called()

    def test_empty_list_creates_no_job_and_the_user_completes(self, ansible_run):
        ansible_run.return_value.events[-1] = fs_paths_event(paths=[])
        r = self.r()
        r.fs_job_runner.run = Mock()
        assert r.do_new_user('alice', 'alice@slac.stanford.edu', 'lcls') is True
        r.fs_job_runner.run.assert_not_called()
        mutations = [c.args[0] for c in r.back_channel.execute.call_args_list]
        assert UserRegistration.USER_STORAGE_GQL in mutations and UserRegistration.REPO_ADD_USER_GQL in mutations

    def test_empty_list_creates_no_repo_job(self, ansible_run):
        ansible_run.return_value.events = [repo_fs_event('runner_on_skipped'),
                                           fs_paths_event(paths=[], play='Create a facility repo')]
        r = handler(RepoRegistration, fs_provisioner='k8s-job')
        r.fs_job_runner = real_runner()
        r.fs_job_runner.run = Mock()
        r.back_channel.execute.side_effect = [{'repo': None}, {'repoUpsert': {'Id': 'repo-1'}},
                                              {'repoUpsertFeature': {'Id': 'f1'}}]
        assert r.do_new_repo(repo='default', facility='lcls', principal='alice') is True
        r.fs_job_runner.run.assert_not_called()

    def test_local_mode_does_not_need_the_task(self, ansible_run):
        ansible_run.return_value.events = ansible_run.return_value.events[:1]
        r = handler(UserRegistration)
        assert r.do_new_user('alice', 'alice@slac.stanford.edu', 'lcls') is True

    def test_run_fs_playbook_without_paths_refuses_in_k8s_mode(self):
        r = self.r()
        with pytest.raises(RuntimeError, match='per request'):
            r.run_fs_playbook('coact/add_user.yaml', tags='home', user='alice')

    def test_the_job_mounts_only_the_listed_paths(self, ansible_run):
        r = self.r()
        rendered = []
        r.fs_job_runner.run = Mock(side_effect=lambda *a: rendered.append(r.fs_job_runner.render(*a)))
        r.do_new_user('alice', 'alice@slac.stanford.edu', 'lcls')
        (job,) = rendered
        pod = job['spec']['template']['spec']
        assert [(m['mountPath'], m.get('subPath')) for m in pod['containers'][0]['volumeMounts']] == [
            ('/tmp', None), ('/sdf/home/a/alice', 'a/alice'), ('/sdf/scratch/users/a/alice', 'users/a/alice'),
            ('/sdf/sw/scs/user/skel', 'user/skel')]
        assert [v['name'] for v in pod['volumes']] == ['tmp', 'sdf-home', 'sdf-scratch', 'sdf-sw-scs']
        args = json.loads(pod['containers'][0]['args'][3])
        assert args['coact_fs_paths'] == FS_PATHS


# ---------------------------------------------------------------------------
# facility ids at startup
# ---------------------------------------------------------------------------

class TestFacilityIdsStartup:

    def test_k8s_job_loads_the_file(self):
        r = handler(UserRegistration, fs_provisioner='k8s-job')
        assert r.facility_ids['lcls']['lcls_instr_gids']['xpp'] == 1100

    def test_k8s_job_without_the_env_fails(self, monkeypatch):
        monkeypatch.delenv('COACTD_FACILITY_IDS')
        with pytest.raises(coactd.FacilityIdsError, match='COACTD_FACILITY_IDS'):
            handler(UserRegistration, fs_provisioner='k8s-job')

    def test_k8s_job_with_a_bad_file_fails(self, monkeypatch, tmp_path):
        bad = tmp_path / 'ids.yaml'
        bad.write_text('lcls: {lcls_psdatmgr_uid: psdatmgr}\n')
        monkeypatch.setenv('COACTD_FACILITY_IDS', str(bad))
        with pytest.raises(coactd.FacilityIdsError):
            handler(RepoRegistration, fs_provisioner='k8s-job')

    def test_local_ignores_it(self, monkeypatch):
        monkeypatch.setenv('COACTD_FACILITY_IDS', '/nonexistent.yaml')
        assert handler(UserRegistration).facility_ids == {}

    @pytest.mark.parametrize('command', ['userregistration', 'reporegistration'])
    def test_cli_startup_error_is_a_clean_exit(self, monkeypatch, command):
        from unittest.mock import patch
        from click.testing import CliRunner
        monkeypatch.delenv('COACTD_FACILITY_IDS')
        with patch.object(coactd, 'run_registration') as run:
            result = CliRunner().invoke(coactd.coactd, [command],
                                        env={'COACT_PASSWORD': 'pw', 'COACTD_FS_PROVISIONER': 'k8s-job'}, obj={})
        assert result.exit_code == 1
        assert 'COACTD_FACILITY_IDS' in result.output
        run.assert_not_called()


# ---------------------------------------------------------------------------
# the manifest a sample UserAccount would submit
# ---------------------------------------------------------------------------

def test_render_sample_user_account_job(ansible_run, capsys):
    """Run with -s to see the Job manifest a UserAccount for alice@lcls would create."""
    r = handler(UserRegistration, fs_provisioner='k8s-job')
    runner = FsJobRunner(template_path=TEMPLATE_PATH, namespace='coact', batch_api=Mock(), core_api=Mock(),
                         log=Mock())
    rendered = []
    runner.run = Mock(side_effect=lambda *args: rendered.append(runner.render(*args)))
    r.fs_job_runner = runner
    r.do_new_user('alice', 'alice@slac.stanford.edu', 'lcls')

    (job,) = rendered
    container = job['spec']['template']['spec']['containers'][0]
    assert container['args'][:3] == ['/app/fs-provision.sh', 'coact/add_user.yaml', 'home,facility,sshkey']
    assert json.loads(container['args'][3])['ldap_user_uidNumber'] == 12345
    assert job['metadata']['labels']['coact.slac.stanford.edu/request-id'] == '6553f0c2a1b2c3d4e5f60718'
    with capsys.disabled():
        print('\n--- Job manifest for a sample UserAccount (alice@lcls) ---')
        print(yaml.safe_dump(job, sort_keys=False))


# ---------------------------------------------------------------------------
# Startup: LDAP credentials in k8s-job mode
# ---------------------------------------------------------------------------

class TestLdapCredentialsAtStartup:

    def test_local_and_dry_run_need_none(self, monkeypatch):
        monkeypatch.delenv('COACTD_LDAP_PASSWORD_FILE', raising=False)
        monkeypatch.delenv('COACTD_LDAP_PRINCIPAL', raising=False)
        handler(UserRegistration).check_ldap_credentials()
        handler(UserRegistration, fs_provisioner='k8s-job', dry_run=True).check_ldap_credentials()

    @pytest.mark.parametrize('principal, password', [
        (None, 'present'), ('coact@SDF.SLAC.STANFORD.EDU', None),
        ('coact@SDF.SLAC.STANFORD.EDU', 'missing'), ('coact@SDF.SLAC.STANFORD.EDU', 'empty'),
    ])
    def test_k8s_job_refuses_to_start_without_them(self, monkeypatch, tmp_path, principal, password):
        path = tmp_path / 'password'
        if password == 'present':
            path.write_bytes(b'k')
        elif password == 'empty':
            path.write_bytes(b'')
        for var, value in (('COACTD_LDAP_PRINCIPAL', principal), ('COACTD_LDAP_PASSWORD_FILE', password and str(path))):
            if value is None:
                monkeypatch.delenv(var, raising=False)
            else:
                monkeypatch.setenv(var, value)
        with pytest.raises(SystemExit, match='COACTD_LDAP_PRINCIPAL'):
            handler(UserRegistration, fs_provisioner='k8s-job').check_ldap_credentials()

    def test_k8s_job_starts_with_them(self, monkeypatch, tmp_path):
        (tmp_path / 'password').write_bytes(b'k')
        monkeypatch.setenv('COACTD_LDAP_PRINCIPAL', 'coact@SDF.SLAC.STANFORD.EDU')
        monkeypatch.setenv('COACTD_LDAP_PASSWORD_FILE', str(tmp_path / 'password'))
        handler(UserRegistration, fs_provisioner='k8s-job').check_ldap_credentials()
