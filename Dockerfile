# Container image for the Coact daemons

# ---------------------------------------------------------------------------
# Slurm client build
#
# The Slurm client ships in the image rather than being mounted from the
# node's /opt/slurm, so the pod needs no hostPath.  SLURM_VERSION must track
# the S3DF slurmctld/slurmdbd: a client newer than the servers is unsupported.
# ---------------------------------------------------------------------------
FROM rockylinux:9 AS slurm-build

ARG http_proxy
ARG https_proxy
ARG no_proxy

ARG SLURM_VERSION=25.11.8
ARG SLURM_SHA256=34ace13f81011add6094569d13bfc4006ad8868201c2236e2905443c7e526393

# munge-devel and readline-devel live in CRB; libjwt-devel in EPEL.
# libjwt and json-c are what make configure build auth_slurm and auth_jwt
# (src/plugins/auth/Makefile.am: `if WITH_JWT ... SUBDIRS += jwt slurm`);
# without them it silently builds munge only.  auth/slurm is for slurm-int.
RUN dnf -y install epel-release dnf-plugins-core \
 && dnf config-manager --set-enabled crb \
 && dnf -y --setopt=install_weak_deps=False install \
      gcc make bzip2 perl python3 \
      munge-devel readline-devel \
      libjwt-devel json-c-devel \
 && dnf clean all

WORKDIR /build
RUN curl -fsSLo slurm.tar.bz2 "https://download.schedmd.com/slurm/slurm-${SLURM_VERSION}.tar.bz2" \
 && echo "${SLURM_SHA256}  slurm.tar.bz2" | sha256sum -c - \
 && tar xjf slurm.tar.bz2 --strip-components=1 \
 && rm slurm.tar.bz2

# Same prefix as the S3DF RPMs (/opt/slurm/slurm-<ver>, with slurm-curr
# symlinked to it), so PATH and SLURM_BIN_DIR are unchanged from bare metal.
RUN ./configure \
      --prefix=/opt/slurm/slurm-${SLURM_VERSION} \
      --libdir=/opt/slurm/slurm-${SLURM_VERSION}/lib64 \
      --sysconfdir=/etc/slurm \
      --disable-slurmrestd \
 && make -j"$(nproc)" \
 && make install \
 && rm -rf /opt/slurm/slurm-${SLURM_VERSION}/share /opt/slurm/slurm-${SLURM_VERSION}/include \
 && test -e /opt/slurm/slurm-${SLURM_VERSION}/lib64/slurm/auth_munge.so \
 && test -e /opt/slurm/slurm-${SLURM_VERSION}/lib64/slurm/auth_slurm.so \
 && test -e /opt/slurm/slurm-${SLURM_VERSION}/lib64/slurm/auth_jwt.so \
 && test -x /opt/slurm/slurm-${SLURM_VERSION}/sbin/sackd \
 && test -e /opt/slurm/slurm-${SLURM_VERSION}/lib64/slurm/accounting_storage_slurmdbd.so

# ---------------------------------------------------------------------------
# Runtime image
# ---------------------------------------------------------------------------
FROM rockylinux:9

ARG SLURM_VERSION=25.11.8

LABEL org.opencontainers.image.source=https://github.com/slaclab/sdf-cli
LABEL org.opencontainers.image.description="Coact daemons (slurm job import, facility overage, user registration, filesystem provisioning Jobs)"
LABEL edu.stanford.slac.slurm.version="${SLURM_VERSION}"

COPY --from=ghcr.io/astral-sh/uv:0.12.12@sha256:73d2665b478d8fa2de1cf105c6841f8e9cb6b09e568fc7700440c09f8fcd7ac4 /uv /uvx /bin/

# Build behind the SDF proxy with:
#   podman build --build-arg https_proxy=http://sdfproxy.sdf.slac.stanford.edu:3128 .
ARG http_proxy
ARG https_proxy
ARG no_proxy

# ---------------------------------------------------------------------------
# OS packages
#
# krb5-workstation + cyrus-sasl-gssapi: kinit from the ESO-mounted keytab and
# `ldapmodify -Y GSSAPI` as coact-bot (the registration Deployment).
# openssh-clients pulls in openssh, which has ssh-keygen: the fs Job makes the
# users' ~/.ssh/s3df keys with it.  Nothing in the image uses ssh itself.
# acl: setfacl/getfacl for ansible.posix.acl on the repo/experiment dirs.
# util-linux-core: findmnt, for sdf-ansible's wekafs/nfs4 guards in the fs Job.
# ---------------------------------------------------------------------------
RUN dnf -y install epel-release \
 && dnf -y --setopt=install_weak_deps=False --setopt=tsflags=nodocs install \
      munge \
      readline \
      libjwt \
      json-c \
      openldap-clients \
      krb5-workstation \
      cyrus-sasl-gssapi \
      acl \
      util-linux-core \
      openssh-clients \
      python3.12 \
      python3.12-pip \
      tini \
      tzdata \
      procps-ng \
      which \
      glibc-langpack-en \
      shadow-utils \
      ca-certificates \
 && dnf clean all \
 && rm -rf /var/cache/dnf /var/cache/yum

# Align the munge uid/gid with the SDF hosts
ARG MUNGE_UID=16952
ARG MUNGE_GID=3761
# usermod only re-owns the home directory, so the rest of munge's tree is
# re-owned explicitly -- munged refuses directories it does not own.
RUN groupmod -g $MUNGE_GID munge \
 && usermod  -u $MUNGE_UID -g $MUNGE_GID munge \
 && chown -R munge:munge /etc/munge /var/lib/munge /var/log/munge /run/munge

# slurm.conf names SlurmUser=slurm and the Slurm client refuses to parse it
# unless that user resolves.  SDF hosts create it locally (sdf-ansible
# install_slurm.yaml), not in LDAP, so the image does the same.
ARG SLURM_UID=16924
# Group slurm gets the same id, so the sackd sidecar can run as 16924:16924.
RUN groupadd --system --gid $SLURM_UID slurm \
 && useradd --system --no-create-home --uid $SLURM_UID --gid $SLURM_UID --shell /sbin/nologin slurm

# The fixed non-root uid jobs-import (and the other daemons) run as: coact-bot
ARG COACT_BOT_UID=48362
ARG COACT_BOT_GID=1034
RUN groupadd --gid $COACT_BOT_GID oh \
 && useradd --uid $COACT_BOT_UID --gid $COACT_BOT_GID --create-home \
      --home-dir /home/coact-bot --shell /sbin/nologin coact-bot

COPY --from=slurm-build /opt/slurm /opt/slurm
RUN ln -s slurm-${SLURM_VERSION} /opt/slurm/slurm-curr \
 && echo /opt/slurm/slurm-curr/lib64 > /etc/ld.so.conf.d/slurm.conf \
 && ldconfig \
 && for f in lib64/slurm/auth_munge.so lib64/slurm/auth_slurm.so lib64/slurm/auth_jwt.so sbin/sackd bin/sacct; do \
      if ldd "/opt/slurm/slurm-curr/$f" | grep 'not found'; then echo "unresolved libraries: $f" >&2; exit 1; fi; \
    done

# ---------------------------------------------------------------------------
# Runtime environment
# ---------------------------------------------------------------------------
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON=/usr/bin/python3.12 \
    UV_LINK_MODE=copy \
    SLURM_BIN_DIR=/opt/slurm/slurm-curr/bin \
    SLURM_CONF=/run/slurm/conf/slurm.conf \
    PATH=/opt/venv/bin:/opt/slurm/slurm-curr/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    TZ=America/Los_Angeles \
    LANG=en_US.UTF-8 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# Dependency layer first so code changes do not invalidate the resolve.
COPY pyproject.toml uv.lock /app/
RUN uv sync --frozen --no-install-project --no-dev

COPY . /app
RUN uv sync --frozen --no-dev

# sdf-ansible's repo/experiment tasks use ansible.posix.acl, which ansible-core
# does not ship.  Installed system-wide (a default collections path), so it
# works for coact-bot and for the fs Job alike.
ARG ANSIBLE_POSIX_VERSION=2.2.2
RUN ansible-galaxy collection install --no-cache "ansible.posix:==${ANSIBLE_POSIX_VERSION}" \
      -p /usr/share/ansible/collections \
 && test -d /usr/share/ansible/collections/ansible_collections/ansible/posix

# ---------------------------------------------------------------------------
# Identity / auth configuration
# ---------------------------------------------------------------------------
COPY etc/nsswitch.conf /etc/nsswitch.conf
COPY etc/krb5.conf     /etc/krb5.conf
COPY etc/ldap.conf     /etc/openldap/ldap.conf
RUN install -d -m 0755 /data

COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
COPY munge-sidecar.sh     /usr/local/bin/munge-sidecar.sh
# auth/slurm clusters (slurm-int): sackd sidecar instead of munged.
COPY sackd-sidecar.sh     /usr/local/bin/sackd-sidecar.sh
RUN chmod 0755 /usr/local/bin/docker-entrypoint.sh /usr/local/bin/munge-sidecar.sh \
      /usr/local/bin/sackd-sidecar.sh /app/import-jobs.sh \
      /app/fs-provision.sh

# tini forwards signals and reaps children; the entrypoint execs the
# container's command (a CronJob's job, the long-running registration daemon,
# or a coact-fs-provision Job's /app/fs-provision.sh) so the container exits
# with that command's own exit code and the command receives SIGTERM directly.
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/docker-entrypoint.sh"]
CMD ["python3", "/app/sdf_click.py", "--help"]
