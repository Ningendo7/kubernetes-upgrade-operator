# Development

The project follows the standard kubebuilder v4 layout; [AGENTS.md](../AGENTS.md) lists the layout and the `make` targets.

## Tests

`make test` runs the unit and envtest suites with the race detector, locally and in CI. The envtest suite reconciles four NodeGroupUpgrades at once, and state that reconcile workers share, such as `k8sutil.Sightings` and the adapter registry, has a test that uses it from several goroutines, so a missing lock fails the run. The race detector finds only races that a test makes happen: give new shared state a test like those.

`make test-scale` and `make test-chaos` each run a whole upgrade against an envtest API server, with a stand-in adapter in place of the executor pods and a manager wired as `cmd/main.go` wires it. They take minutes, so `make test` skips them and the Weekly workflow runs them. The scale test upgrades 1,003 nodes, the largest group an upgrade starts with, and fails when the API requests per node, the size of the objects the operator writes, the slowest reconcile or the whole upgrade go over a budget of about twice what they measure. Raise a budget only for a cost the change means to add. The chaos test upgrades a control plane and three node pools at once while a share of the operator's API requests fail, some writes are stored but answered with an error, and the manager is replaced every few seconds. The upgrade must still finish with every node at the target version. No group may begin a batch while one of its nodes is still upgrading, upgrade a node that is not cordoned, or have more nodes cordoned than its batch. Each run logs its seed, and `STRESS_SEED=<seed> make test-chaos` replays its faults. `STRESS_TEST_LOG=<file>` keeps the manager's log of either test.

`make test-e2e` and `make test-e2e-ha` upgrade a real Kind cluster, with one control-plane node and three. Kind installs the kubelet as a plain binary. The workers are given theirs from the Kubernetes Debian packages first, so each run replaces the kubelet both ways. Kind sets a `kind://` providerID, so the single-node run's groups are `Generic`. The HA run annotates its nodes to be `Kubeadm`, and puts HAProxy, configured as [operating.md](operating.md) says, in front of the API servers in place of Kind's load balancer. It also checks that no worker goes `NotReady` while the control plane is upgraded. The operator cannot upgrade a kubelet installed from an rpm. `make test-executor-rpm` checks that preflight and the upgrade both refuse such a node before anything on it changes. `make test-executor-deps` checks the install of the kubelet package's missing dependencies against each distro's archive.

## The Helm chart

The chart in `charts/chart` is generated from `config/` by `make helm-generate`, which also reapplies what the chart adds on top of the kubebuilder plugin's output. CI fails when the committed chart differs from a fresh one, so change `config/` (or the files under `hack/helm/`) and regenerate rather than editing the chart. The alert rules and the Grafana dashboard reach the chart the same way: `make helm-generate` copies `config/prometheus/alerts.yaml` and `config/grafana/dashboard.json` into `charts/chart/files/`, which the chart's own templates read. `make test-alerts` unit-tests the rules as the chart renders them.

## Releasing

Pushing a `vX.Y.Z` tag on `main` runs `.github/workflows/release.yml`. It waits for every other check on that commit to pass. It then builds both images for amd64 and arm64, signs and scans them, and publishes the chart as an OCI artifact. `smoke-release.yml` installs the published chart anonymously and upgrades a Kind cluster with it. Only after that does the workflow move `:latest` and create the GitHub Release.

GHCR makes a new package private. After a fork's first release push, make `kubernetes-upgrade-operator`, `kubernetes-upgrade-operator-executor` and `charts/kubernetes-upgrade-operator` public in the packages' settings, then re-run the failed jobs.

Between releases, `.github/workflows/weekly.yml` fails when dl.k8s.io has a Kubernetes patch the checksum table does not pin (add it with `hack/update-checksums.sh`), when a pinned checksum is not that of an artifact Kubernetes signed, or when the released images have a fixable high or critical vulnerability (a new release rebuilds them).

To pin a Kubernetes version, add it to `KUBE_VERSIONS` in `hack/update-checksums.sh` and run the script; it needs `cosign` (`hack/install-tool.sh cosign`) and `gpg`. It verifies each new binary's signature against the Kubernetes release signer and the package repository's signature against `hack/pkgs.k8s.io-release-key.asc`, and refuses anything that does not verify; CI checks that every entry a change adds or alters verifies. Replace that key file only with a copy of the same key, `DE15B14486CD377B9E876E1A234654DA9A296436`, such as one with a later expiry; the script refuses any other.
