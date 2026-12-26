#!/bin/sh
# Puts HAProxy, configured as docs/operating.md tells kubeadm HA clusters
# to configure their load balancer, in place of the one kind runs in front
# of the API servers, so the HA e2e upgrade runs behind that configuration.
# The new container takes the old one's name, address, published port and
# kind labels: the API server certificates, every kubeconfig and kind
# delete cluster keep working.
#
# Usage: haproxy-lb.sh <kind cluster> <haproxy image>
set -eu
CLUSTER="$1"
IMAGE="$2"
TOOL="${CONTAINER_TOOL:-docker}"
LB="${CLUSTER}-external-load-balancer"

ip() { ${TOOL} inspect -f "{{(index .NetworkSettings.Networks \"kind\").$2}}" "$1"; }

# Read from the container's settings rather than its state, so that a
# second run finds them even on a container that is not running.
HOST_PORT="$(${TOOL} inspect -f \
  '{{with index .HostConfig.PortBindings "6443/tcp"}}{{(index . 0).HostIp}}:{{(index . 0).HostPort}}{{end}}' "${LB}")"
[ -n "${HOST_PORT}" ] || { echo "could not read the port ${LB} publishes" >&2; exit 1; }

if [ "$(${TOOL} inspect -f '{{.Config.Image}}' "${LB}")" = "${IMAGE}" ]; then
  echo "${LB} already runs ${IMAGE}"
else
  IPV4="$(ip "${LB}" IPAddress)"
  IPV6="$(ip "${LB}" GlobalIPv6Address)"
  [ -n "${IPV4}" ] || { echo "could not read ${LB}'s address" >&2; exit 1; }

  CFG="$(mktemp)"
  trap 'rm -f "${CFG}"' EXIT
  # TCP passthrough, as the API servers terminate TLS. The timeouts only
  # bound idle connections; watches stay open far longer than the defaults.
  cat > "${CFG}" <<'EOF'
global
  log stdout format raw local0 info

defaults
  log global
  mode tcp
  timeout connect 5s
  timeout client 10m
  timeout server 10m

frontend apiserver
  bind :::6443 v4v6
  default_backend control-plane

backend control-plane
  option httpchk GET /readyz
  http-check expect status 200
  default-server inter 2s fall 2 rise 2 on-marked-down shutdown-sessions
EOF
  for node in $(${TOOL} ps --filter "label=io.x-k8s.kind.cluster=${CLUSTER}" \
    --filter "label=io.x-k8s.kind.role=control-plane" --format '{{.Names}}' | sort); do
    echo "  server ${node} $(ip "${node}" IPAddress):6443 check check-ssl verify none" >> "${CFG}"
  done
  grep -q "^  server " "${CFG}" || { echo "found no control-plane nodes of ${CLUSTER}" >&2; exit 1; }
  # The copy keeps the file's mode, and the image runs HAProxy as a user of
  # its own.
  chmod 0644 "${CFG}"

  ${TOOL} rm -f "${LB}" >/dev/null
  set -- --name "${LB}" --hostname "${LB}" --network kind --ip "${IPV4}" \
    --label "io.x-k8s.kind.cluster=${CLUSTER}" --label io.x-k8s.kind.role=external-load-balancer \
    --publish "${HOST_PORT}:6443" --restart on-failure
  [ -z "${IPV6}" ] || set -- "$@" --ip6 "${IPV6}"
  ${TOOL} create "$@" "${IMAGE}" >/dev/null
  ${TOOL} cp "${CFG}" "${LB}:/usr/local/etc/haproxy/haproxy.cfg"
  ${TOOL} start "${LB}" >/dev/null
fi

# HAProxy sends traffic to a server only once its checks pass, so the API
# answering through it means at least one API server is ready.
for _ in $(seq 60); do
  if curl -ksf --max-time 2 "https://${HOST_PORT}/readyz" >/dev/null; then
    echo "${LB} runs ${IMAGE} and the API answers through it"
    exit 0
  fi
  sleep 2
done
echo "the API did not answer through ${LB} after two minutes" >&2
${TOOL} logs --tail 20 "${LB}" >&2
exit 1
