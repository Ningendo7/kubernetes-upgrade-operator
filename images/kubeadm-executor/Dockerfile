# This image's only job is to nsenter into the host's namespaces and hand
# off to whatever's already on the host (kubeadm's own package manager,
# curl, systemctl). It deliberately does NOT bundle kubeadm/kubelet
# binaries, curl, or a package manager itself - once nsenter switches
# namespaces, commands resolve against the HOST's own binaries and
# filesystem, not this image's. Keeping this image's own footprint this
# small is itself a hardening measure: it runs with SYS_ADMIN on every
# node it touches, so less software in here means less attack surface.
FROM debian:12-slim

# The base image lags Debian's security updates, so its packages are
# upgraded too: a release ships the fixes available when it is built.
RUN apt-get update && \
    apt-get upgrade -y && \
    apt-get install -y --no-install-recommends util-linux && \
    rm -rf /var/lib/apt/lists/*

COPY upgrade.sh /usr/local/bin/upgrade.sh
COPY preflight.sh /usr/local/bin/preflight.sh
RUN chmod 0755 /usr/local/bin/upgrade.sh /usr/local/bin/preflight.sh

ENTRYPOINT ["/usr/local/bin/upgrade.sh"]