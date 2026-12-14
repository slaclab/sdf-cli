"""
Click-based implementation of the Coactd command group.

This module defines a click.Group whose subcommands are registered with
click decorators; sdf_click.py attaches it to the root CLI.

The Coactd commands handle:
- User registration workflows (account creation, shell changes)
- Repository maintenance workflows (creation, membership, compute allocations)
- Request subscription streaming
"""

import asyncio
import json
import os
import signal
import time
import uuid
from loguru import logger
from enum import Enum
from typing import Any, Optional, List
from math import ceil
from timeit import default_timer as timer
from pathlib import Path

import click
import pendulum as pdl
from gql import gql
from gql.transport.exceptions import TransportError
from graphql import OperationDefinitionNode, OperationType
from websockets.exceptions import WebSocketException

import jinja2
import smtplib
from email.message import EmailMessage

import ansible_runner

# Import base classes from modules.base
from .base import GraphQlMixin, common_options, configure_logging_from_verbose, graphql_options
from .utils.graphql import GraphQlSubscriber
from .fsjob import FacilityIdsError, facility_extravars, load_facility_ids

# Using loguru logger

# Define context settings to support -h for help
CONTEXT_SETTINGS = dict(help_option_names=['-h', '--help'])

COACT_ANSIBLE_RUNNER_PATH = './ansible-runner/'


def ansible_runner_settings() -> dict:
    """Where ansible-runner reads its project and writes its artifacts.

    Read from the environment on every call.  Unset, everything is as on bare
    metal: the project and the artifacts both live under ./ansible-runner/.
    The container image is read-only, so its Deployment points
    COACT_ANSIBLE_ARTIFACT_DIR at an emptyDir and caps how many artifact
    directories are kept with COACT_ANSIBLE_ROTATE_ARTIFACTS.
    """
    return {
        'private_data_dir': os.environ.get('COACT_ANSIBLE_RUNNER_PATH') or COACT_ANSIBLE_RUNNER_PATH,
        'artifact_dir': os.environ.get('COACT_ANSIBLE_ARTIFACT_DIR') or None,
        'rotate_artifacts': int(os.environ.get('COACT_ANSIBLE_ROTATE_ARTIFACTS') or 0),
    }


def is_mutation(document) -> bool:
    """True if a gql() document contains a mutation operation."""
    return any(
        isinstance(d, OperationDefinitionNode) and d.operation == OperationType.MUTATION
        for d in getattr(document, 'definitions', ())
    )


class DryRunBackChannel:
    """A dry run's back channel: queries go through, mutations are logged and skipped.

    Wraps the gql Client a registration handler writes Coact records with, so no
    handler's --dry-run can upsert anything, whichever code path it takes.  A
    skipped mutation returns None, so a handler that reads a mutation's result
    stops there; in a dry run that only means "would mark incomplete" is logged.
    """

    def __init__(self, client, log):
        self._client = client
        self._log = log

    def execute(self, document, *args, **kwargs):
        if is_mutation(document):
            names = [d.name.value for d in document.definitions
                     if isinstance(d, OperationDefinitionNode) and d.name]
            variables = args[0] if args else kwargs.get('variable_values')
            self._log.warning(f"dry run: would send mutation {', '.join(names) or '(unnamed)'} with {variables}")
            return None
        return self._client.execute(document, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._client, name)


# Order of class inheritance important
class RequestStatus(str, Enum):
    APPROVED = 'Approved'
    NOT_ACTED_ON = 'NotActedOn'
    REJECTED = 'Rejected'
    COMPLETED = 'Complete'
    INCOMPLETE = 'Incomplete'


FS_PROVISIONERS = ('local', 'k8s-job')


class AnsibleRunner:
    """Mixin class for running Ansible playbooks.

    fs_provisioner picks where the filesystem half of a playbook (sdf-ansible's
    coact_fs tasks) runs:
      local    in-process, like everything else, as on bare metal (root on sdfmgr002);
      k8s-job  in a short-lived coact-fs-provision Job (modules/fsjob.py), because the
               registration Deployment is coact-bot with no capabilities.  Every
               in-process run then passes coact_become=false, plus the principal and
               password file from COACTD_LDAP_PRINCIPAL / COACTD_LDAP_PASSWORD_FILE when set.
    Neither mode uses SSH.
    """
    # Using loguru logger
    ident = None
    fs_provisioner: str = 'local'
    fs_job_runner = None
    # k8s-job only: the fixed facility uids/gids (COACTD_FACILITY_IDS) the Job
    # needs, since it has no NSS to resolve psdatmgr, ps-data, ...
    facility_ids: dict = {}

    def fs_facility_vars(self, facility: str, repo: Optional[str] = None) -> dict:
        """The fixed facility ids for a filesystem Job (fsjob.facility_extravars)."""
        return facility_extravars(self.facility_ids, facility, repo)

    def in_process_extravars(self) -> dict:
        """Extravars every in-process run gets on top of its own."""
        extra = {}
        if self.fs_provisioner == 'k8s-job':
            extra['coact_become'] = False
        if os.environ.get('COACTD_LDAP_PASSWORD_FILE'):
            extra['ldap_password_file'] = os.environ['COACTD_LDAP_PASSWORD_FILE']
        if os.environ.get('COACTD_LDAP_PRINCIPAL'):
            extra['ldap_principal'] = os.environ['COACTD_LDAP_PRINCIPAL']
        return extra

    def check_ldap_credentials(self) -> None:
        """k8s-job mode kinits with the principal's password, so without --dry-run a
        missing principal or password file is fatal at startup rather than at every request."""
        if self.fs_provisioner != 'k8s-job' or getattr(self, 'dry_run', False):
            return
        password_file = os.environ.get('COACTD_LDAP_PASSWORD_FILE', '')
        if not os.environ.get('COACTD_LDAP_PRINCIPAL') or not password_file \
                or not os.path.isfile(password_file) or os.path.getsize(password_file) == 0:
            raise SystemExit("k8s-job mode needs COACTD_LDAP_PRINCIPAL and a non-empty password file at "
                             "COACTD_LDAP_PASSWORD_FILE (or --dry-run)")

    def run_playbook(
        self,
        playbook: str,
        private_data_dir: Optional[str] = None,
        tags: str = 'all',
        dry_run: bool = False,
        **kwargs
    ) -> Optional[ansible_runner.runner.Runner]:
        name = Path(playbook).name
        # The handler's own --dry-run always wins, so a caller that forgets to
        # pass dry_run cannot run a playbook during a dry run.
        dry_run = dry_run or getattr(self, 'dry_run', False)
        kwargs.update(self.in_process_extravars())
        settings = ansible_runner_settings()
        if private_data_dir is not None:
            settings['private_data_dir'] = private_data_dir
        if not dry_run:
            r = ansible_runner.run(
                playbook=playbook,
                tags=tags,
                extravars=kwargs,
                suppress_env_files=True,
                # Unique per run
                ident=f'{self.ident}_{name}:{tags}_{time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())}_{uuid.uuid4().hex[:6]}',
                cancel_callback=lambda: None,
                **settings
            )
            self.logger.debug(r.stats)
            if not r.rc == 0:
                raise Exception("AnsibleRunner failed")
            return r
        else:
            self.logger.warning(f"dry run: not running playbook {playbook} tags={tags} extravars={kwargs}")
            return None

    def fs_jobs(self):
        if self.fs_job_runner is None:
            from .fsjob import FsJobRunner
            self.fs_job_runner = FsJobRunner(log=self.logger)
        return self.fs_job_runner

    def run_fs_playbook(self, playbook: str, tags: str, fs_paths: Optional[list] = None,
                        dry_run: bool = False, **kwargs) -> None:
        """Run filesystem tags: in-process (local) or as a coact-fs-provision Job (k8s-job).

        In k8s-job mode kwargs are the Job's only input: fsjob validates every one,
        and the caller must include the ldap_user_* facts, since the Job runs with
        coact_skip_ldap=true.  fs_paths (from request_fs_paths()) is the request's
        coact_fs_paths: the Job mounts exactly those directories, and an empty
        list means there is nothing to do, so no Job.  A Job that does not
        succeed raises, so the request ends Incomplete.
        """
        if self.fs_provisioner != 'k8s-job':
            self.run_playbook(playbook, tags=tags, dry_run=dry_run, **kwargs)
            return
        if dry_run or getattr(self, 'dry_run', False):
            self.logger.warning(f"dry run: not creating a filesystem Job for {playbook} tags={tags} extravars={kwargs}")
            return
        if fs_paths is None:
            raise RuntimeError(f"no coact_fs_paths for {playbook} tags={tags}: the Job's mounts are per request")
        if not fs_paths:
            self.logger.info(f"{playbook} tags={tags}: '{self.FS_PATHS_TASK}' listed no directories; no filesystem Job")
            return
        self.fs_jobs().run(str(self.ident), playbook, tags, kwargs, fs_paths)

    # The identity task (add_user.yaml tags ldap, add_repo.yaml tags
    # coact_identity) that lists the directories this request's filesystem
    # tasks touch, as fact coact_fs_paths: [{path, read_only}].
    FS_PATHS_TASK = 'gather fs paths'
    FS_PATHS_FACT = 'coact_fs_paths'

    # The events a task's outcome on a host is reported in.  ansible-runner's
    # runner_on_skipped carries no 'res', so playbook_task_res() cannot see it.
    TASK_RESULT_EVENTS = ('runner_on_ok', 'runner_on_skipped', 'runner_on_failed', 'runner_on_unreachable')

    def request_fs_paths(self, runner, what: str) -> Optional[list]:
        """coact_fs_paths from the single ok result of 'gather fs paths' in an in-process run.

        Searched by task name across plays.  No result, a skip, or more than
        one ok result raises (the request ends Incomplete): the Job's mounts
        must come from exactly one answer.  The list is then checked against
        the Job template (fsjob.plan_mounts), so a bad path also fails here,
        before anything is written to coact.  None for a dry run.
        """
        if runner is None:  # dry run
            return None
        oks, others = [], []
        for e in getattr(runner, 'events', None) or []:
            data = e.get('event_data') or {}
            if e.get('event') not in self.TASK_RESULT_EVENTS or data.get('task') != self.FS_PATHS_TASK:
                continue
            (oks if e['event'] == 'runner_on_ok' and not (data.get('res') or {}).get('skipped') else others).append(e)
        if others:
            raise RuntimeError(f"'{self.FS_PATHS_TASK}' did not succeed for {what} ({others[-1]['event']}); "
                               f"cannot tell which directories the filesystem Job may mount")
        if len(oks) != 1:
            raise RuntimeError(f"'{self.FS_PATHS_TASK}' reported {len(oks)} ok results for {what}, expected exactly one; "
                               f"cannot tell which directories the filesystem Job may mount")
        res = oks[0]['event_data'].get('res') or {}
        facts = res.get('ansible_facts') or {}
        if self.FS_PATHS_FACT not in facts:
            raise RuntimeError(f"'{self.FS_PATHS_TASK}' did not set {self.FS_PATHS_FACT} for {what}")
        paths = facts[self.FS_PATHS_FACT]
        try:
            self.fs_jobs().plan(paths)
        except Exception as e:
            raise RuntimeError(f"bad {self.FS_PATHS_FACT} for {what}: {e}") from e
        self.logger.info(f"{what}: filesystem Job paths {paths}")
        return paths

    def playbook_events(self, runner: ansible_runner.runner.Runner) -> dict:
        for e in runner.events:
            if 'event_data' in e:
                yield e['event_data']

    def playbook_task_res(self, runner: ansible_runner.runner.Runner, play: str, task: str) -> dict:
        for e in self.playbook_events(runner):
            if 'play' in e and play == e['play'] and 'task' in e and task == e['task'] and 'res' in e:
                return e['res']


class EmailRunner:
    """Mixin class for sending emails."""
    # Using loguru logger
    smtp_server = None
    subject_prefix = '[Coact] '
    j2 = jinja2.Environment()

    def send_email(self, receiver, body, sender='s3df-help@slac.stanford.edu', subject=None, smtp_server=None, vars={}):
        msg = EmailMessage()
        msg['Subject'] = self.subject_prefix + str(subject)
        msg['From'] = sender
        msg['To'] = receiver
        t = self.j2.from_string(body)
        msg.set_content(t.render(**vars))
        server = smtp_server if smtp_server else self.smtp_server
        if not server:
            raise Exception("No smtp server configured")
        s = smtplib.SMTP(server)
        self.logger.info(f"sending email {msg}")
        s.send_message(msg)
        return s.quit()


# ============================================================================
# Registration Base Class
# ============================================================================

class Registration(GraphQlSubscriber, AnsibleRunner):
    """Base class for servicing Coact Requests."""
    # Using loguru logger
    back_channel = None
    request_types: List[str] = []

    SUBSCRIPTION_STR = """
        subscription( $clientName: String ) {
            requests( clientName: $clientName ) {
                theRequest {
                    Id
                    reqtype
                    approvalstatus
                    eppn
                    preferredUserName
                    reponame
                    facilityname
                    principal
                    username
                    actedat
                    actedby
                    requestedby
                    timeofrequest
                    shell
                    clustername
                    start
                    end
                    percentOfFacility
                    allocated
                }
                operationType
            }
        }
    """

    # Errors that mean the subscription itself died, as opposed to a request
    # failing.  run_forever reconnects on these.
    CONNECTION_ERRORS = (TransportError, WebSocketException, OSError, asyncio.TimeoutError)

    def __init__(self, username: str, client_name: str, password: str,
                 dry_run: bool = False, grouper_password_file: str = None, fs_provisioner: str = 'local',
                 facility_ids: Optional[dict] = None):
        self.logger = logger
        self.username = username
        self.password = password
        self.client_name = client_name
        self.dry_run = dry_run
        self.grouper_password_file = grouper_password_file
        if fs_provisioner not in FS_PROVISIONERS:
            raise ValueError(f"fs_provisioner must be one of {', '.join(FS_PROVISIONERS)}, not {fs_provisioner!r}")
        self.fs_provisioner = fs_provisioner
        if fs_provisioner == 'k8s-job':
            # Fail at startup, not on the first lcls request.
            if facility_ids is None:
                path = os.environ.get('COACTD_FACILITY_IDS')
                if not path:
                    raise FacilityIdsError("COACTD_FS_PROVISIONER=k8s-job needs COACTD_FACILITY_IDS "
                                           "(the coact-facility-ids ConfigMap's facility-ids.yaml)")
                facility_ids = load_facility_ids(path)
            self.facility_ids = facility_ids
        else:
            self.facility_ids = facility_ids or {}
        self.stopping = False
        self.busy = False
        # Testing a real run
        self.only_users = {u.strip() for u in os.environ.get('COACTD_ONLY_USERS', '').split(',') if u.strip()}

    def resolve_password(self) -> str:
        """The GraphQL password from --password / COACT_PASSWORD, whitespace stripped."""
        return self._normalize_password(self.password)

    def handle_sigterm(self, signum, frame):
        """Stop taking new requests, but let the one in progress finish.

        A pod deleted in the middle of add_user.yaml would otherwise leave a
        half-provisioned user whose request is still Approved.  Only sets a
        flag, never raises: raising from here could land after the server has
        handed over an event but before it is processed, losing it for good.
        While idle, subscribe() notices the flag within a second and returns;
        after an event, run() checks it before waiting for the next one.
        """
        self.stopping = True
        if self.busy:
            self.logger.warning(f"received signal {signum}: finishing request {self.ident} before exiting")
        else:
            self.logger.warning(f"received signal {signum} while idle: exiting")

    def run_forever(self, max_reconnects: int = 0, reconnect_delay: float = 5.0, stable_after: float = 60.0) -> None:
        """run(), reconnecting when the websocket drops.

        The sync gql subscribe() only runs its event loop while waiting for the
        next event, so a long playbook run cannot answer the server's websocket
        pings and the connection is usually gone by the time it finishes.  That
        is expected, so reconnect (as the bare-metal `while sleep 5` loop did)
        rather than exit and walk the kubelet into CrashLoopBackOff.  Only
        max_reconnects consecutive failures (connections that die within
        stable_after seconds) exit the process.  max_reconnects=0 exits on the
        first drop.
        """
        failures = 0
        while True:
            started = time.monotonic()
            try:
                self.run()
                reason = "subscription ended"
            except self.CONNECTION_ERRORS as e:
                reason = f"{type(e).__name__}: {e}"
            if self.stopping:
                self.logger.info("stopped")
                return
            if time.monotonic() - started >= stable_after:
                failures = 0
            failures += 1
            if failures > max_reconnects:
                self.logger.error(f"subscription lost ({reason}); giving up after {failures} consecutive attempt(s)")
                raise SystemExit(1)
            self.logger.warning(f"subscription lost ({reason}); reconnecting in {reconnect_delay}s "
                                f"(attempt {failures} of {max_reconnects})")
            time.sleep(reconnect_delay)
            if self.stopping:
                self.logger.info("stopped")
                return

    def run(self):
        """Main entry point - connect and process subscription requests."""
        self.check_ldap_credentials()
        password = self.resolve_password()
        # Connect to GraphQL
        self.back_channel = self.connect_graph_ql(
            username=self.username,
            password=password,
            timeout=60
        )
        sub = self.connect_subscriber(
            username=self.username,
            password=password
        )
        if self.dry_run:
            # Queries still run (a handler needs their answers to get anywhere);
            # mutations are logged and skipped.
            self.back_channel = DryRunBackChannel(self.back_channel, self.logger)
            self.logger.warning("dry run: no playbooks run, no coact mutations sent, and requests are left as they are")
        elif self.only_users:
            self.logger.warning(f"COACTD_ONLY_USERS: enacting requests for {', '.join(sorted(self.only_users))} "
                                f"only; every other request is handled as a dry run")
        self.logger.info(f"filesystem provisioner: {self.fs_provisioner}")

        for req_id, op_type, req_type, approval, req in self.subscribe(
            self.SUBSCRIPTION_STR,
            var={"clientName": self.client_name},
            should_stop=lambda: self.stopping
        ):
            self.busy = True
            try:
                self.process(req_id, op_type, req_type, approval, req)
            finally:
                self.busy = False
            if self.stopping:
                self.logger.info("stopping after the current request")
                break

    def process(self, req_id, op_type, req_type, approval, req):
        """Do one request; with COACTD_ONLY_USERS set, anyone else's request is a dry run."""
        user = req.get('username') or req.get('preferredUserName')
        if self.dry_run or not self.only_users or user in self.only_users:
            return self._process(req_id, op_type, req_type, approval, req)
        self.logger.warning(f"{req_id}: {user} is not in COACTD_ONLY_USERS; handling it as a dry run")
        live = self.back_channel
        self.dry_run, self.back_channel = True, DryRunBackChannel(live, self.logger)
        try:
            self._process(req_id, op_type, req_type, approval, req)
        finally:
            self.dry_run, self.back_channel = False, live

    def _process(self, req_id, op_type, req_type, approval, req):
        """Do one request and mark it Complete or Incomplete (never in a dry run)."""
        s = timer()
        self.logger.info(f"Processing {req_id}: {op_type} {req_type} - {approval}: {req}")
        self.ident = req_id  # set the request id for ansible runner

        try:
            if req_type in self.request_types:
                result = self.do(req_id, op_type, req_type, approval, req, dry_run=self.dry_run)
                if result:
                    if self.dry_run:
                        self.logger.warning(f"dry run: would mark request {req_id} complete")
                    else:
                        self.logger.info(f"Marking request {req_id} complete")
                        self.markCompleteRequest(req, f'Request {self.ident} completed')
                    e = timer()
                    duration = e - s
                    self.logger.info(f"Done processing {req_id} in {duration:,.02f}s")
                else:
                    self.logger.warning(f"Unknown return for {req_id}, type {op_type}")
            else:
                self.logger.info(f"Ignoring {req_id}")

        except Exception as e:
            end_time = timer()
            duration = end_time - s
            if self.dry_run:
                self.logger.exception(f"dry run: would mark request {req_id} incomplete: {e} in {duration:,.02f}s")
            else:
                self.markIncompleteRequest(req, f'Request {self.ident} did not complete: {e}')
                self.logger.exception(f"Error processing {req_id}: {e} in {duration:,.02f}s")

    def do(self, req_id: str, op_type: Any, req_type: Any, approval: str, req: dict, dry_run: bool) -> bool:
        """Process a request. Subclasses must override this method."""
        raise NotImplementedError('do() is abstract')

    USER_POSIX_GROUP_UPDATE_GQL = gql("""
        mutation userPosixGroupUpdate($username: String!, $gidnumber: Int!, $present: Boolean!) {
            userPosixGroupUpdate(username: $username, gidnumber: $gidnumber, present: $present) {
                secondaryGidNumbers
            }
        }
        """)

    def record_posix_group_change(self, user: str, gid_number: int, present: bool) -> None:
        """Tell coact that this user was just added to / removed from the posixGroup with gid_number,
        so coact's stored gids reflect the playbook we just ran. Never raises: the request outcome is the
        LDAP change itself, and the periodic posix sync reconciles anything missed here."""
        try:
            res = self.back_channel.execute(self.USER_POSIX_GROUP_UPDATE_GQL,
                                            {'username': user, 'gidnumber': int(gid_number), 'present': present})
            self.logger.info(f"recorded gid {gid_number} {'present' if present else 'absent'} for {user} in coact: {res['userPosixGroupUpdate']}")
        except Exception as e:
            self.logger.warning(f"could not record gid {gid_number} change for {user} in coact (periodic sync will reconcile): {e}")

    USER_POSIX_INIT_GQL = gql("""
        mutation userPosixInit($username: String!) {
            userPosixInit(username: $username) {
                primaryGid
                secondaryGidNumbers
                syncedAt
            }
        }
        """)

    def record_posix_init(self, user: str) -> None:
        """Ask coact to initialise this newly provisioned user's posix data (primary gid, secondary gids) from
        user-lookup, so the user is served from coact's users collection and kept current by the periodic sync.
        Never raises: registration must still complete. On failure the user keeps working via coact's live
        user-lookup fallback, but the periodic sync will not pick them up; an admin can re-run userPosixInit."""
        try:
            res = self.back_channel.execute(self.USER_POSIX_INIT_GQL, {'username': user})
            self.logger.info(f"initialised posix data for {user} in coact: {res['userPosixInit']}")
        except Exception as e:
            self.logger.warning(f"could not initialise posix data for {user} in coact (re-run userPosixInit for this user to fix): {e}")


# ============================================================================
# Create the main coactd group
# ============================================================================

@click.group(name='coactd', help="Coact daemon/workflow processing tools", context_settings=CONTEXT_SETTINGS)
@click.pass_context
def coactd(ctx):
    """Coactd command group for processing Coact requests and workflows."""
    ctx.ensure_object(dict)


def registration_options(f):
    """Decorator for common registration command options.

    --username and --password (COACT_PASSWORD) come from graphql_options, as
    for the other containerized commands; there is no --password-file.
    """
    f = graphql_options(f)
    f = click.option(
        '--client-name',
        default=None,
        help='Subscriber queue name to connect to'
    )(f)
    f = click.option(
        '--dry-run',
        is_flag=True,
        default=False,
        help='Do not run any ansible playbooks, send any coact mutations, or mark any requests Complete/Incomplete'
    )(f)
    f = click.option(
        '--fs-provisioner',
        envvar='COACTD_FS_PROVISIONER',
        type=click.Choice(FS_PROVISIONERS),
        default='local',
        show_envvar=True,
        show_default=True,
        help='Where filesystem tasks run: local (in-process, bare metal) or k8s-job (a coact-fs-provision Job)'
    )(f)
    f = click.option(
        '--max-reconnects',
        envvar='COACT_MAX_RECONNECTS',
        default=0,
        type=click.IntRange(min=0),
        show_envvar=True,
        show_default=True,
        help='Reconnect this many consecutive times when the subscription drops before exiting'
    )(f)
    return f


def run_registration(handler: Registration, max_reconnects: int) -> None:
    """Run a registration handler until it is stopped, finishing the current request on SIGTERM."""
    signal.signal(signal.SIGTERM, handler.handle_sigterm)
    handler.run_forever(max_reconnects=max_reconnects)


# ============================================================================
# UserRegistration Command
# ============================================================================

class UserRegistration(Registration):
    """Workflow for user creation."""
    request_types = ['UserAccount', 'UserChangeShell']

    USER_UPSERT_GQL = gql("""
        mutation userUpsert($user: UserInput!) {
            userUpsert(user: $user) {
                Id
            }
        }
        """)

    USER_STORAGE_GQL = gql("""
        mutation userStorageAllocationUpsert($user: UserInput!, $userstorage: UserStorageInput!) {
            userStorageAllocationUpsert(user: $user, userstorage: $userstorage) {
                Id
            }
        }
        """)

    REPO_ADD_USER_GQL = gql("""
        mutation repoAddUser($repo: RepoInput!, $user: UserInput!) {
            repoAddUser(repo: $repo, user: $user) { Id }
        }
        """)

    USER_CHANGE_SHELL_GQL = gql("""
        mutation userUpdate($user: UserInput!) {
            userUpdate(user: $user) { Id }
        }
        """)

    def do(self, req_id, op_type, req_type, approval, req, dry_run):
        user = req.get('preferredUserName', None)
        facility = req.get('facilityname', None)
        eppn = req.get('eppn', None)

        if approval in [RequestStatus.APPROVED]:
            if req_type == 'UserAccount':
                assert user and facility and eppn
                return self.do_new_user(user, eppn, facility)
            elif req_type == 'UserChangeShell':
                user = req.get('username', None)
                shell = req.get('shell', None)
                assert user and shell
                return self.do_change_shell(user, shell)
        else:
            self.logger.info(f"Ignoring {approval} state request")
            return None

    def do_change_shell(self, user: str, shell: str, playbook: str = "set_user_shell.yaml") -> bool:
        self.logger.info(f"Changing shell for user {user} using {playbook}")
        if self.dry_run:
            self.logger.warning(f"dry run: would run {playbook} with user={user} user_login_shell={shell} "
                                f"in-process (an LDAP change only), then set the shell in coact")
            return True
        runner = self.run_playbook(playbook, user=user, user_login_shell=shell)
        user_id = self.back_channel.execute(
            self.USER_CHANGE_SHELL_GQL,
            {'user': {"username": user, "shell": shell}}
        )
        return True

    # add_user.yaml's filesystem tags for the k8s-job Job, in bare-metal order.
    # (facility.yml is tagged home as well as facility, as it always was.)
    # No sshkey: ~/.ssh/s3df keys are made as the user at first login by a
    # login-node profile.d script; local mode still runs it.
    NEW_USER_FS_TAGS = ('home', 'facility')
    # The 'gather user ldap facts' results the filesystem Job gets as extravars,
    # since it runs with coact_skip_ldap=true.
    LDAP_FACTS = ('ldap_user_uidNumber', 'ldap_user_gidNumber', 'ldap_user_homedir',
                  'ldap_user_default_shell', 'ldap_user_gecos')

    def do_new_user(self, user: str, eppn: str, facility: str, playbook: str = "coact/add_user.yaml") -> bool:
        self.logger.info(f"Creating user {user} at facility {facility} using {playbook}")
        if self.dry_run:
            # The ldap facts the coact records are built from only exist after a real run.
            where = ('one coact-fs-provision Job' if self.fs_provisioner == 'k8s-job' else 'in-process')
            self.logger.warning(f"dry run: would run {playbook} with user={user} user_facility={facility}: "
                                f"tags ldap,shell in-process, tags {','.join(self.NEW_USER_FS_TAGS)} {where}; "
                                f"then upsert the user, storage and default repo membership in coact")
            return True

        # enable ldap
        runner = self.run_playbook(playbook, user=user, user_facility=facility, tags='ldap')
        ldap_facts = self.playbook_task_res(runner, 'Create user', 'gather user ldap facts')['ansible_facts']
        self.logger.debug(f"ldap facts: {ldap_facts}")
        fs_paths = None
        if self.fs_provisioner == 'k8s-job':
            fs_paths = self.request_fs_paths(runner, f"new user {user} at {facility}")
        shell = self.run_playbook(playbook, user=user, user_facility=facility, tags='shell')

        user_create_req = {
            'user': {
                'username': user,
                'eppns': [eppn],
                'shell': ldap_facts['ldap_user_default_shell'],
                'preferredemail': eppn,
                'uidnumber': int(ldap_facts['ldap_user_uidNumber']),
                'fullname': ldap_facts['ldap_user_gecos'],
            }
        }
        self.logger.debug(f"upserting user record {user_create_req}")
        user_id = self.back_channel.execute(self.USER_UPSERT_GQL, user_create_req)
        self.logger.debug(f"upserted user {user_id}")

        # record the user's gids in coact now, before any repo membership change can $addToSet on top of them
        self.record_posix_init(user)

        user_storage_req = {
            'user': {
                'username': user,
            },
            'userstorage': {
                'username': user,
                'purpose': "home",
                'gigabytes': 25,
                'storagename': "sdfhome",
                'rootfolder': ldap_facts['ldap_user_homedir'],
            }
        }

        if self.fs_provisioner == 'k8s-job':
            # home dir, scratch and facility dirs: one Job, no credentials (no ssh key, see NEW_USER_FS_TAGS).
            self.run_fs_playbook(playbook, tags=','.join(self.NEW_USER_FS_TAGS), fs_paths=fs_paths,
                                 user=user, user_facility=facility, force_copy_skel=False,
                                 **{k: ldap_facts[k] for k in self.LDAP_FACTS},
                                 **self.fs_facility_vars(facility))
            self.logger.debug(f"upserting user storage record {user_storage_req}")
            self.back_channel.execute(self.USER_STORAGE_GQL, user_storage_req)
        else:
            # configure home directory
            self.run_playbook(playbook, user=user, user_facility=facility, tags='home', force_copy_skel=False)
            self.logger.debug(f"upserting user storage record {user_storage_req}")
            self.back_channel.execute(self.USER_STORAGE_GQL, user_storage_req)
            # sshkeys
            self.run_playbook(playbook, user=user, user_facility=facility, tags='sshkey')
            # do any facility specific tasks
            self.run_playbook(playbook, user=user, user_facility=facility, tags='facility')

        # No SSSD flush: the login nodes pick the user up when their cache expires.

        # always register user with the facility's default Repo
        add_user_req = {
            'repo': {'facility': facility, 'name': 'default'},
            'user': {'username': user},
        }
        self.logger.debug(f"add to default repo {add_user_req}")
        self.back_channel.execute(self.REPO_ADD_USER_GQL, add_user_req)

        return True


@coactd.command(name='userregistration')
@common_options
@registration_options
@click.pass_context
def user_registration(ctx, verbose, username, password, client_name, dry_run, fs_provisioner, max_reconnects):
    """Workflow for user creation and shell changes.

    Handles UserAccount and UserChangeShell request types.
    """
    configure_logging_from_verbose(verbose)
    ctx.obj['verbose'] = verbose

    try:
        handler = UserRegistration(
            username=username,
            password=password,
            client_name=client_name or 'sdf-bot-UserRegistration',
            dry_run=dry_run,
            fs_provisioner=fs_provisioner
        )
    except FacilityIdsError as e:
        raise click.ClickException(str(e)) from e
    run_registration(handler, max_reconnects)


# ============================================================================
# RepoRegistration Command
# ============================================================================

class RepoRegistration(Registration):
    """Workflow for repo maintenance."""
    request_types = [
        'NewRepo',
        'RepoMembership',
        'RepoRemoveUser',
        'RepoChangeComputeRequirement',
        'RepoComputeAllocation',
        'RepoUpdateFeature'
    ]

    # facilities whose repos get a POSIX group minted in Grouper at creation time
    GROUPER_FACILITIES = ('cryoem', 'lsstsci')

    REPO_USERS_GQL = gql("""
      query getRepoUsers ( $repo: RepoInput! ) {
        repo( filter: $repo ) {
            users
        }
      }""")

    COMPUTE_ALLOCATION_UPSERT_GQL = gql("""
        mutation repoComputeAllocationUpsert($repo: RepoInput!, $repocompute: RepoComputeAllocationInput!, $qosinputs: [QosInput!]!) {
            repoComputeAllocationUpsert(repo: $repo, repocompute: $repocompute, qosinputs: $qosinputs) {
                Id
            }
        }
        """)

    REPO_CURRENT_COMPUTE_REQUIREMENT_GQL = gql("""
        query repo( $repo: RepoInput! ) {
          repo(filter: $repo) {
            Id
            name
            facility
            users
            features {
              name
              options
              state
            }
            computerequirement
            currentComputeAllocations {
              Id
              clustername
              start
              end
              percentOfFacility
              cpus: allocatedCpusCount
              memory: allocatedMemGb
              nodes: allocatedNodesCount
              gpus: allocatedGpusCount
            }
          }
        }
        """)

    FACILITY_CURRENT_COMPUTE_CGL = gql("""
        query facility( $facility: String! ) {
          facility(filter: {name: $facility}) {
            name
            computeallocations {
              clustername
            }
            computepurchases {
              clustername
              purchased
              burstNodes
            }
          }
        }
    """)

    CLUSTER_NODE_RESOURCES_CGL = gql("""
        query clusters( $cluster: String! ) {
          clusters(filter: {name: $cluster}) {
            name
            nodecpucount
            nodememgb
            nodegpucount
          }
        }
    """)

    REPO_CURRENT_COMPUTE_ALLOCATIONS_CGL = gql("""
        query repo( $facility: String!, $repo: String! ) {
          repo(filter: {facility: $facility, name: $repo}) {
            facility
            name
            currentComputeAllocations {
              clustername
              end
              start
            }
          }
        }
        """)

    def do(self, req_id, op_type, req_type, approval, req, dry_run):
        user = req.get('username', None)
        repo = req.get('reponame', None)
        facility = req.get('facilityname', None)
        principal = req.get('principal', None)

        if approval in [RequestStatus.APPROVED]:
            if req_type == 'NewRepo':
                assert repo and facility and principal
                return self.do_new_repo(repo, facility, principal)

            elif req_type in ('RepoMembership', 'RepoRemoveUser'):
                action = 'present' if req_type == 'RepoMembership' else 'absent'
                assert user and repo and facility
                return self.do_repo_membership(user=user, repo=repo, facility=facility, action=action, dry_run=dry_run)

            elif req_type == 'RepoComputeAllocation':
                clustername = req.get('clustername', None)
                percent = req.get('percentOfFacility', 100.)
                allocated = req.get('allocated', None)
                start = pdl.parse(req.get('start', None), timezone='UTC')
                end = req.get('end', None)
                if end is not None:
                    end = pdl.parse(end, timezone='UTC')
                return self.do_repo_compute_allocation(
                    repo, facility, clustername, percent, allocated, start, end, dry_run=dry_run
                )

            elif req_type == 'RepoChangeComputeRequirement':
                requirement = req.get('computerequirement', None)
                assert repo and facility and requirement
                return self.do_compute_requirement(repo, facility, requirement)

            elif req_type == 'RepoUpdateFeature':
                return self.do_feature(repo, facility)

        return None

    def do_new_repo(
        self,
        repo: str,
        facility: str,
        principal: str,
        default_repo_allocation_percent=0,
        repo_allocation_start=None,
        repo_allocation_end_delta=None
    ) -> bool:
        if repo_allocation_start is None:
            repo_allocation_start = pdl.today().in_tz('UTC')
        if repo_allocation_end_delta is None:
            repo_allocation_end_delta = pdl.duration(years=5)

        # for qualifying facilities, create a POSIX group via Grouper
        repo_gid = None
        grouper_name = ""
        uses_grouper = facility.lower() in self.GROUPER_FACILITIES
        if uses_grouper:
            grouper_name = f"sdf-{facility.lower()}-{repo.lower()}"
            try:
                if not self.grouper_password_file:
                    raise ValueError(f"Grouper password file must be provided for {facility} repos")
                grouper_kwargs = dict(
                    grouper_name=grouper_name,
                    state="present",
                    grouper_description=f"POSIX group for {facility} {repo} repository access",
                    grouper_password_file=self.grouper_password_file
                )
                grouper_runner = self.run_playbook("coact/grouper.yml", **grouper_kwargs)
                repo_gid, __dict__ = self.extract_grouper_values(
                    grouper_runner,
                    default_group_name=grouper_name
                )
                self.logger.info(
                    f"Retrieved grouper values for {facility}:{repo}: gid={repo_gid}"
                )
                if repo_gid is not None:
                    self.logger.info(f"Retrieved repo GID for {facility}:{repo}: {repo_gid}")
                else:
                    self.logger.warning(f"No GID found in grouper playbook results for {facility}:{repo}")
                    raise RuntimeError("Unable to fetch gid from grouper.")
            except Exception as e:
                self.logger.warning(f"Failed to create grouper POSIX group for {facility}:{repo}: {e}")
                raise

        # Query current users and leaders from database if repo already exists
        repo_users = [principal]  # Default to just principal for new repos
        repo_leaders = [principal]  # Default to principal as leader for new repos
        repo_req = {'facility': facility, 'name': repo}
        REPO_USERS_GQL = gql("""
            query repo($facility: String!, $name: String!) {
                repo(filter: {facility: $facility, name: $name}) {
                    users
                    leaders
                }
            }
            """)
        try:
            repo_data = self.back_channel.execute(REPO_USERS_GQL, repo_req)

            # repo: null means "not found" - use defaults
            if repo_data.get('repo') is None:
                self.logger.info(f"Repo {facility}:{repo} not found in database, creating new with principal only")
            elif repo_data.get('repo'):
                # Repo exists - preserve existing users and leaders
                if repo_data['repo'].get('users'):
                    repo_users = repo_data['repo']['users']
                    self.logger.info(f"Found existing repo {facility}:{repo} with {len(repo_users)} users: {repo_users}")
                    # Ensure principal is in the list
                    if principal not in repo_users:
                        repo_users.append(principal)

                # Preserve existing leaders
                if repo_data['repo'].get('leaders'):
                    repo_leaders = repo_data['repo']['leaders']
                    self.logger.info(f"Found existing repo {facility}:{repo} with {len(repo_leaders)} leaders: {repo_leaders}")
                    # Ensure principal is in the leaders list
                    if principal not in repo_leaders:
                        repo_leaders.append(principal)
        except Exception as e:
            # Query failed due to other error - do not proceed
            error_msg = f"Failed to query existing repo data for {facility}:{repo}: {e}"
            self.logger.error(error_msg)
            raise RuntimeError(
                f"Cannot safely proceed with NewRepo: database query failed. "
                f"Proceeding with defaults could overwrite existing users/leaders. "
                f"Original error: {e}"
            ) from e

        # run the facility tasks for this repo
        repo_vars = dict(
            facility=facility,
            repo=repo,
            repo_principal=principal,
            repo_users=repo_users,
            gidNumber=repo_gid,
            groupName=grouper_name
        )
        if self.fs_provisioner == 'k8s-job':
            # Fixed facility ids first: an unknown lcls instrument fails the
            # request before anything is created.
            fs_ids = self.fs_facility_vars(facility, repo)
            # LDAP/Slurm here, then the repo/experiment dirs in a Job.
            runner = self.run_playbook("coact/add_repo.yaml", tags='coact_identity', **repo_vars)
            fs_ids.update(self.repo_fs_ids(runner, facility, repo))
            fs_paths = self.request_fs_paths(runner, f"new repo {facility}:{repo}")
            self.run_fs_playbook("coact/add_repo.yaml", tags='coact_fs', fs_paths=fs_paths, **repo_vars, **fs_ids)
        else:
            self.run_playbook("coact/add_repo.yaml", **repo_vars)

        leaders = repo_leaders
        users = repo_users

        # write back to coact the repo information
        repo_create_req = {
            'repo': {
                'name': repo,
                'facility': facility,
                'principal': principal,
                'leaders': leaders,
                'users': users,
            }
        }
        self.logger.info(f"upserting repo record {repo_create_req}")
        REPO_UPSERT_GQL = gql("""
            mutation repoUpsert($repo: RepoInput! ) {
                repoUpsert(repo: $repo) {
                    Id
                }
            }
            """)
        repo_upserted = self.back_channel.execute(REPO_UPSERT_GQL, repo_create_req)
        repo_id = repo_upserted['repoUpsert']['Id']

        # Create a parameterized feature upsert mutation
        FEATURE_UPSERT_GQL = gql("""
            mutation repoUpsert($repo: RepoInput!, $feature: RepoFeatureInput!) {
                repoUpsertFeature(repo: $repo, feature: $feature) {
                    Id
                }
            }
        """)

        # Create slurm feature
        slurm_feature_req = {
            'repo': {'Id': repo_id},
            'feature': {'name': 'slurm', 'state': True, 'options': []}
        }
        self.back_channel.execute(FEATURE_UPSERT_GQL, slurm_feature_req)

        # Create posixgroup feature if GID was obtained from grouper
        if repo_gid is not None:
            posixgroup_options = [json.dumps({
                "name": grouper_name,
                "gidNumber": int(repo_gid)
            })]

            posixgroup_feature_req = {
                'repo': {'Id': repo_id},
                'feature': {
                    'name': 'posixgroup',
                    'state': True,
                    'options': posixgroup_options
                }
            }

            try:
                self.back_channel.execute(FEATURE_UPSERT_GQL, posixgroup_feature_req)
                self.logger.info(f"Created posixgroup feature for {facility}:{repo} with GID {repo_gid}")
            except Exception as e:
                self.logger.warning(f"Failed to create posixgroup feature for {facility}:{repo}: {e}")

        return True

    # add_repo.yaml's play, and its identity task that looks up the per-request
    # ids the filesystem Job needs (it has no LDAP).
    ADD_REPO_PLAY = 'Create a facility repo'
    REPO_FS_IDS_TASK = 'gather repo fs ids'
    REPO_FS_IDS = {'lcls': 'lcls_repo_gid', 'lsstsci': 'repo_principal_uidNumber'}

    def playbook_task_result(self, runner, play: str, task: str):
        """(event name, res) of the last result for this task, or None if the task never reported one."""
        found = None
        for e in getattr(runner, 'events', None) or []:
            data = e.get('event_data') or {}
            if e.get('event') in self.TASK_RESULT_EVENTS and data.get('play') == play and data.get('task') == task:
                found = (e['event'], data.get('res') or {})
        return found

    def repo_fs_ids(self, runner, facility: str, repo: str) -> dict:
        """lcls_repo_gid / repo_principal_uidNumber from the in-process coact_identity run.

        Only lcls and lsstsci need one, and only the key that facility needs is
        passed on.  sdf-ansible deliberately skips the task for repos whose fs
        tasks are skipped too (default, lcls data and ps-*, lsstsci data): a
        skipped result means no ids are needed.  A task that ran without setting
        the key, or that never reported at all, fails the request here, with a
        clear note, rather than in the Job.  The value is passed as is (a string
        on ansible-core 2.16); fsjob's validation turns it into an int.
        """
        if runner is None:  # dry run
            return {}
        key = self.REPO_FS_IDS.get(facility.lower())
        if key is None:
            return {}
        result = self.playbook_task_result(runner, self.ADD_REPO_PLAY, self.REPO_FS_IDS_TASK)
        if result is None:
            raise RuntimeError(f"add_repo.yaml's '{self.REPO_FS_IDS_TASK}' task did not run for {facility}:{repo} "
                               f"(play '{self.ADD_REPO_PLAY}'); cannot create the repo directories without {key}")
        event, res = result
        if event == 'runner_on_skipped' or res.get('skipped'):
            self.logger.info(f"'{self.REPO_FS_IDS_TASK}' skipped for {facility}:{repo}: no repo fs ids needed")
            return {}
        value = (res.get('ansible_facts') or {}).get(key)
        if value in (None, ''):
            raise RuntimeError(f"add_repo.yaml's '{self.REPO_FS_IDS_TASK}' task did not set {key} "
                               f"for {facility}:{repo}; cannot create the repo directories without it")
        return {key: value}

    def extract_grouper_values(self, runner: ansible_runner.runner.Runner, default_group_name: str = ""):
        """Extract gid and group name from grouper playbook events.

        Ansible callbacks can emit task results in different shapes depending on
        task type (`s3df_grouper`, `debug`, `set_fact`). This method scans all
        events and picks the first non-empty gid and group name found.
        """

        def _clean(v):
            if v is None:
                return None
            if isinstance(v, str):
                v = v.strip()
                return v if v else None
            return str(v)

        gid = None
        group_name = _clean(default_group_name)

        for event_data in self.playbook_events(runner):
            res = event_data.get('res', None)
            if not isinstance(res, dict):
                continue

            facts = res.get('ansible_facts', {})
            facts = facts if isinstance(facts, dict) else {}
            msg = res.get('msg', None)
            msg = msg if isinstance(msg, dict) else {}

            candidates_gid = [
                res.get('gid', None),
                facts.get('gid', None),
                msg.get('gid', None),
                (res.get('group', {}) if isinstance(res.get('group', {}), dict) else {}).get('idIndex', None),
            ]
            candidates_group_name = [
                res.get('group_name', None),
                facts.get('group_name', None),
                msg.get('group_name', None),
                (res.get('group', {}) if isinstance(res.get('group', {}), dict) else {}).get('name', None),
            ]

            for candidate in candidates_gid:
                cleaned = _clean(candidate)
                if cleaned is not None:
                    gid = cleaned
                    break

            for candidate in candidates_group_name:
                cleaned = _clean(candidate)
                if cleaned is not None:
                    group_name = cleaned
                    break

            if gid is not None and group_name is not None:
                break

        return gid, group_name or ""

    def upsert_repo_compute_allocation(
        self,
        repo_id: str,
        cluster: str,
        percent: int,
        allocated_resource: float,
        start: pdl.DateTime,
        end: Optional[str],
        default_end_delta=None,
        dry_run: bool = False
    ):
        if default_end_delta is None:
            default_end_delta = pdl.duration(years=5)

        # must have an end
        if not end or end == '':
            end = start + default_end_delta
            end = end.isoformat()

        def format_datetime(iso, round_off=None):
            iso = str(iso).replace(' ', 'T').replace('+00:00', 'Z')
            if '.' not in iso:
                iso = iso.replace('Z', '.000000Z')
            return iso

        compute_allocation_req = {
            'repo': {'Id': repo_id},
            'repocompute': {
                'repoid': repo_id,
                'clustername': cluster,
                'percentOfFacility': percent,
                'allocated': allocated_resource,
                'start': format_datetime(start),
                'end': format_datetime(end)
            },
        }
        self.logger.info(f'upserting {compute_allocation_req}')
        REPO_COMPUTE_ALLOCATION_UPSERT_GQL = gql("""
            mutation repo( $repo: RepoInput!, $repocompute: RepoComputeAllocationInput! ) {
              repoComputeAllocationUpsert( repo: $repo, repocompute: $repocompute ){
                Id
                currentComputeAllocations {
                  Id
                  clustername
                  end
                  start
                }
              }
            }
        """)
        resp = self.back_channel.execute(REPO_COMPUTE_ALLOCATION_UPSERT_GQL, compute_allocation_req)
        self.logger.info(f'modified {resp}')
        return resp

    def facility_compute_ceiling(self, facility: str, cluster: str) -> tuple:
        """The facility's purchased node count and its absolute burst headroom on this cluster.

        Burst is an absolute number of nodes the facility may run above its purchase.
        Returns (None, 0.0) when the facility has no purchase on the cluster; there is
        nothing to burst from in that case.
        """
        resp = self.back_channel.execute(self.FACILITY_CURRENT_COMPUTE_CGL, {'facility': facility})
        for purchase in resp['facility'].get('computepurchases') or []:
            if purchase.get('clustername', '').lower() == cluster.lower():
                return purchase.get('purchased'), purchase.get('burstNodes') or 0.0
        self.logger.warning(f"No compute purchase for {facility}@{cluster}; not applying any burst")
        return None, 0.0

    def cluster_node_resources(self, cluster: str) -> Optional[dict]:
        """The cluster's per node cpus, memory (GB) and gpus; None when the cluster is unknown."""
        resp = self.back_channel.execute(self.CLUSTER_NODE_RESOURCES_CGL, {'cluster': cluster})
        for c in resp.get('clusters') or []:
            if c.get('name', '').lower() == cluster.lower():
                return c
        self.logger.warning(f"No cluster definition for {cluster}; not applying a facility resource ceiling")
        return None

    def get_feature(self, repo_obj, name):
        state = None
        feature = None
        for i in repo_obj['features']:
            if 'name' in i and i['name'] == name:
                state = i['state'] if 'state' in i else None
                feature = i
                break
        return state, feature

    def do_repo_compute_allocation(
        self,
        repo: str,
        facility: str,
        cluster: str,
        percent: int,
        allocated_resource: float,
        start: pdl.DateTime,
        end: Optional[str],
        dry_run: bool = False
    ):
        """Does all the necessary tasks to setup a new or existing Repo."""
        self.logger.info(f"set repo compute allocation {facility}:{repo} at {cluster} to {percent}% ({allocated_resource} nodes) between {start} - {end}")

        def _get_allocation_info():
            repo_req = {'repo': {'facility': facility, 'name': repo}}
            resp = self.back_channel.execute(self.REPO_CURRENT_COMPUTE_REQUIREMENT_GQL, repo_req)
            repo_obj = resp['repo']
            assert facility == repo_obj['facility'] and repo == repo_obj['name']
            assert 'features' in repo_obj
            return repo_obj

        repo_obj = _get_allocation_info()

        # validate that the slurm feature is enabled
        enable_slurm, slurm_feature = self.get_feature(repo_obj, 'slurm')
        self.logger.info(f"slurm feature for {facility}:{repo} enabled? {enable_slurm}: {slurm_feature}")

        if not enable_slurm:
            # remove users
            ensure_users = self.run_playbook(
                'coact/slurm/ensure-users.yaml',
                users=','.join(repo_obj['users']),
                facility=facility,
                repo=repo,
                partitions=cluster,
                state='absent',
                dry_run=dry_run
            )
            # remove the account
            ensure_repos = self.run_playbook(
                'coact/slurm/ensure-repo.yaml',
                facility=facility,
                repo=repo,
                partition=cluster,
                state='absent',
                dry_run=dry_run
            )
            return True
        else:
            # upsert the record
            resp = self.upsert_repo_compute_allocation(
                repo_obj['Id'], cluster, percent, allocated_resource, start, end
            )

            # fetch it again to obtain the correct resources with the new percentage
            repo_obj = _get_allocation_info()

            # determine the alloc resources for this partition
            resources = [
                alloc for alloc in repo_obj['currentComputeAllocations']
                if 'clustername' in alloc and alloc['clustername'] == cluster
            ]

            if len(resources) != 1:
                raise Exception("Could not determine allocation resources")
            r = resources.pop(0)

            # node limits only apply facility wide on <fac>:_regular_@<part>, which may burst an absolute
            # number of nodes above the purchase. cpu and memory there burst with it, gpus stay at the
            # purchase, and each repo gets its raw allocation.
            purchased, burst_nodes = self.facility_compute_ceiling(facility, cluster)

            extravars = {}
            if purchased and purchased > 0:
                burst_ceiling = int(ceil(purchased + burst_nodes))
                extravars['facility_nodes'] = burst_ceiling
                per_node = self.cluster_node_resources(cluster)
                if per_node:
                    nodes = ceil(purchased)
                    # zero means the cluster has none of that resource, so leave it unlimited
                    extravars['facility_cpus'] = int(burst_ceiling * (per_node.get('nodecpucount') or 0)) or -1
                    extravars['facility_memory'] = int(burst_ceiling * (per_node.get('nodememgb') or 0) * 1024) or -1
                    extravars['facility_gpus'] = int(nodes * (per_node.get('nodegpucount') or 0)) or -1

            self.logger.info(
                f"{facility}:{repo}@{cluster} limits cpus={r['cpus']} memory={r['memory']}G gpus={r['gpus']}; "
                f"facility purchased={purchased} burst={burst_nodes} ceiling {extravars or None}"
            )

            # enact it through slurm
            ensure_repos = self.run_playbook(
                'coact/slurm/ensure-repo.yaml',
                facility=facility,
                repo=repo,
                partition=cluster,
                cpus=int(r['cpus']),
                memory=int(r['memory']) * 1024,
                nodes=int(ceil(r['nodes'])),
                gpus=int(r['gpus']),
                state='present',
                dry_run=dry_run,
                **extravars
            )

            # sync users
            ensure_users = self.run_playbook(
                'coact/slurm/ensure-users.yaml',
                users=','.join(repo_obj['users']),
                facility=facility,
                repo=repo,
                partitions=cluster,
                state='sync',
                dry_run=dry_run
            )

            return True

    def get_account_name(self, facility: str, repo: str) -> str:
        account_name = f'{facility}:{repo}'.lower()
        if account_name.endswith(':default'):
            account_name = f'{facility}'.lower()
        return account_name

    def do_repo_membership(self, user: str, repo: str, facility: str, action: str, dry_run: bool = False) -> bool:
        """Update the list of members for this Repo."""
        REPO_CURRENT_CLUSTERS_CGL = gql("""
            query repo( $facility: String!, $repo: String! ) {
              repo(filter: {facility: $facility, name: $repo}) {
                clusters: currentComputeAllocations {
                  name: clustername
                }
                features {
                  name
                  state
                  options
                }
                users
              }
            }
            """)
        runner = self.back_channel.execute(REPO_CURRENT_CLUSTERS_CGL, {'facility': facility, 'repo': repo})
        assert 'repo' in runner
        this = runner['repo']

        assert action in ['present', 'absent']

        # do membership of slurm
        enable_slurm, slurm_feature = self.get_feature(this, 'slurm')
        partitions = [cluster['name'] for cluster in this['clusters']]
        self.logger.info(f"slurm feature for {facility}:{repo} enabled? {enable_slurm}: {slurm_feature}")

        if enable_slurm and len(partitions):
            self.logger.info(f"{action} on user {user} account {facility}:{repo} on partitions {partitions}")
            runner = self.run_playbook(
                'coact/slurm/ensure-users.yaml',
                users=user,
                facility=facility,
                repo=repo,
                partitions=','.join(partitions),
                state=action,
                dry_run=dry_run
            )

        # do membership of netgroups
        enable_netgroup, netgroup_feature = self.get_feature(this, 'netgroup')
        self.logger.info(f"netgroup feature for {facility}:{repo} enabled? {enable_netgroup}: {netgroup_feature}")

        if enable_netgroup:
            netgroup_name = None
            for option in netgroup_feature['options']:
                j = json.loads(option)
                if 'name' in j:
                    netgroup_name = j['name']
            assert netgroup_name is not None
            runner = self.run_playbook(
                'coact/netgroup.yaml',
                user=user,
                users=this['users'],
                name=netgroup_name,
                state=action,
                create=True,
                dry_run=dry_run
            )

        # do membership of posixGroups
        enable_posixgroup, posixgroup_feature = self.get_feature(this, 'posixgroup')
        self.logger.info(f"posixgroup feature for {facility}:{repo} enabled? {enable_posixgroup}: {posixgroup_feature}")

        if enable_posixgroup:
            posixgroup_name = None
            gid_number = None
            for option in posixgroup_feature['options']:
                j = json.loads(option)
                if 'name' in j:
                    posixgroup_name = j['name']
                if 'gidNumber' in j:
                    gid_number = j['gidNumber']
            assert posixgroup_name is not None, "posixgroup not configured in feature options"
            assert gid_number is not None, "gidnumber not configured in feature options"
            runner = self.run_playbook(
                'coact/posixGroup.yaml',
                user=user,
                users=this['users'],
                groupName=posixgroup_name,
                gidNumber=gid_number,
                state=action,
                create=True,
                dry_run=dry_run
            )
            if not dry_run:
                self.record_posix_group_change(user, gid_number, present=(action == 'present'))

        # finish up and mark record
        user_req = {
            "repo": {"name": repo, "facility": facility},
            "user": {"username": user}
        }

        if action == 'present':
            REPO_APPEND_USER_GQL = gql("""
                mutation repoAppendMember($repo: RepoInput!, $user: UserInput!) {
                  repoAppendMember(repo: $repo, user: $user) {
                      Id
                  }
                }""")
            self.back_channel.execute(REPO_APPEND_USER_GQL, user_req)
        elif action == 'absent':
            REPO_REMOVE_USER_GQL = gql("""
                mutation repoRemoveUser($repo: RepoInput!, $user: UserInput!) {
                  repoRemoveUser(repo: $repo, user: $user) {
                      Id
                  }
                }""")
            try:
                self.back_channel.execute(REPO_REMOVE_USER_GQL, user_req)
            except Exception as e:
                if 'is not a user in repo' not in str(e):
                    raise e

        return True

    def do_compute_requirement(self, repo: str, facility: str, requirement: str, playbook: str = "coact/repo_change_compute_requirement.yaml") -> bool:
        """Change compute requirement for a repo."""
        # get current compute requirement
        repo_data = self.back_channel.execute(
            self.REPO_CURRENT_COMPUTE_REQUIREMENT_GQL,
            {'repo': {'facility': facility, 'name': repo}}
        )
        self.logger.info(f"repo: {repo_data}")
        current = repo_data['repo']['computerequirement']
        users = repo_data['repo']['users']
        users_str = ','.join(users)

        account_name = self.get_account_name(facility, repo)
        self.logger.info(f"setting account {account_name} with users {users_str}")
        self.logger.info(f"change {facility} {repo}'s compute requirement from {current} to {requirement} for users {users_str}")

        QOS_ENUMS = {
            'offshift': 'high',
            'onshift': 'expedite',
            'normal': 'normal',
            'preemptable': 'preemptable',
        }
        allowed_qos = [QOS_ENUMS['normal'], QOS_ENUMS['preemptable']]
        default_qos = QOS_ENUMS[requirement]

        # 1) promote from normal to offshift
        if requirement == 'offshift':
            allowed_qos.append(QOS_ENUMS['offshift'])

        # 2) promote from offshift to onshift
        elif requirement == 'onshift':
            allowed_qos.append(QOS_ENUMS['offshift'])
            allowed_qos.append(QOS_ENUMS['onshift'])

        # 3) promote from normal to onshift
        # add both onshift and offshift qos, set default to onshift

        # 4) demote from onshift to offshift
        # remove onshift qos, set default to offshift

        # 5) demote from offshift to normal
        # remove both onshift and offshift qos, set default to normal

        # 6) demote from onshift to normal
        # remove both onshift and offshift qos, set default to normal

        raise NotImplementedError("do_compute_requirement is not fully implemented")

    def do_feature(self, repo, facility, dry_run: bool = False) -> bool:
        raise NotImplementedError("do_feature not yet implemented")


@coactd.command(name='reporegistration')
@common_options
@registration_options
@click.option(
    '--grouper-password-file',
    default=None,
    type=click.Path(exists=True),
    help='Path to file containing the Grouper service account password'
)
@click.pass_context
def repo_registration(ctx, verbose, username, password, client_name, dry_run, fs_provisioner,
                      max_reconnects, grouper_password_file):
    """Workflow for repository maintenance.

    Handles NewRepo, RepoMembership, RepoRemoveUser, RepoChangeComputeRequirement,
    RepoComputeAllocation, and RepoUpdateFeature request types.
    """
    configure_logging_from_verbose(verbose)
    ctx.obj['verbose'] = verbose

    try:
        handler = RepoRegistration(
            username=username,
            password=password,
            client_name=client_name or 'sdf-bot-RepoRegistration',
            dry_run=dry_run,
            grouper_password_file=grouper_password_file,
            fs_provisioner=fs_provisioner
        )
    except FacilityIdsError as e:
        raise click.ClickException(str(e)) from e
    run_registration(handler, max_reconnects)


# ============================================================================
# Get Command
# ============================================================================

class Get(GraphQlSubscriber):
    """Just streams output from requests subscription."""
    # Using loguru logger

    def __init__(self, username: str, password_file: str):
        self.username = username
        self.password_file = password_file

    def run(self):
        """Stream subscription results."""
        self.connect_subscriber(
            username=self.username,
            password=self.get_password(self.password_file)
        )

        subscription_query = """
            subscription {
                requests {
                    theRequest {
                        reqtype
                        eppn
                        preferredUserName
                    }
                }
            }
        """

        self.logger.info("Starting request subscription stream...")
        for result in self.subscription_client.subscribe(gql(subscription_query)):
            print(result)


@coactd.command(name='get')
@common_options
@click.option(
    '--username',
    default='sdf-bot',
    help='Basic auth username for graphql service'
)
@click.option(
    '--password-file',
    required=True,
    type=click.Path(exists=True),
    help='Basic auth password for graphql service'
)
@click.pass_context
def get_requests(ctx, verbose, username, password_file):
    """Stream output from requests subscription.

    Connects to the GraphQL subscription and prints incoming requests.
    """
    configure_logging_from_verbose(verbose)
    ctx.obj['verbose'] = verbose

    handler = Get(
        username=username,
        password_file=password_file
    )
    handler.run()
