# Development

The project follows the standard kubebuilder v4 layout; [AGENTS.md](../AGENTS.md) lists the layout and the `make` targets.

## The Helm chart

The chart in `charts/chart` is generated from `config/` by `make helm-generate`, which also reapplies what the chart adds on top of the kubebuilder plugin's output. CI fails when the committed chart differs from a fresh one, so change `config/` (or the files under `hack/helm/`) and regenerate rather than editing the chart.

## Releasing

Pushing a `vX.Y.Z` tag on `main` runs `.github/workflows/release.yml`. It waits for every other check on that commit to pass. It then builds both images for amd64 and arm64, signs and scans them, and publishes the chart as an OCI artifact. `smoke-release.yml` installs the published chart anonymously and upgrades a Kind cluster with it. Only after that does the workflow move `:latest` and create the GitHub Release.

GHCR makes a new package private. After a fork's first release push, make `kubernetes-upgrade-operator`, `kubernetes-upgrade-operator-executor` and `charts/kubernetes-upgrade-operator` public in the packages' settings, then re-run the failed jobs.

Between releases, `.github/workflows/weekly.yml` fails when dl.k8s.io has a Kubernetes patch the checksum table does not pin (add it with `hack/update-checksums.sh`), or when the released images have a fixable high or critical vulnerability (a new release rebuilds them).
