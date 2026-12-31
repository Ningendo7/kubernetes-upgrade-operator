# Image URL to use all building/pushing image targets
IMG ?= controller:latest
# Image of the executor Jobs that check and upgrade nodes. Its tag follows
# IMG's, as in the Helm chart, so the two always come from one build.
EXECUTOR_IMG ?= ghcr.io/ningendo7/kubernetes-upgrade-operator-executor:$(lastword $(subst :, ,$(IMG)))
# Writes EXECUTOR_IMG into the manager's EXECUTOR_IMAGE in the manifests it
# filters. The manager refuses an executor image selected by latest.
SET_EXECUTOR_IMAGE = sed '/- name: EXECUTOR_IMAGE$$/{n;s|value: .*|value: ${EXECUTOR_IMG}|;}'
# YEAR defines the year value used for substituting the YEAR placeholder in the boilerplate header.
YEAR ?= $(shell date +%Y)

# Get the currently used golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

# CONTAINER_TOOL defines the container tool to be used for building images.
# Be aware that the target commands are only tested with Docker which is
# scaffolded by default. However, you might want to replace it to use other
# tools. (i.e. podman)
CONTAINER_TOOL ?= docker

# Setting SHELL to bash allows bash commands to be executed by recipes.
# Options are set to exit when a recipe line exits non-zero or a piped command fails.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. The awk command is responsible for reading the
# entire set of makefiles included in this invocation, looking for lines of the
# file as xyz: ## something, and then pretty-format the target and help. Then,
# if there's a line with ##@ something, that gets pretty-printed as a category.
# More info on the usage of ANSI control characters for terminal formatting:
# https://en.wikipedia.org/wiki/ANSI_escape_code#SGR_parameters
# More info on the awk command:
# http://linuxcommand.org/lc3_adv_awk.php

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: manifests
manifests: controller-gen ## Generate ClusterRole and CustomResourceDefinition objects.
	"$(CONTROLLER_GEN)" rbac:roleName=manager-role crd paths="./..." output:crd:artifacts:config=config/crd/bases

.PHONY: generate
generate: controller-gen ## Generate code containing DeepCopy, DeepCopyInto, and DeepCopyObject method implementations.
	"$(CONTROLLER_GEN)" object:headerFile="hack/boilerplate.go.txt",year=$(YEAR) paths="./..."

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

.PHONY: test
test: manifests generate fmt vet setup-envtest ## Run tests.
	KUBEBUILDER_ASSETS="$(shell "$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" go test -race $$(go list ./... | grep -v /e2e) -coverprofile cover.out -timeout 30m

# The stress tests each run a whole upgrade against an API server of their
# own (internal/controller/stress_test.go). They take minutes, so make test
# skips them; the Stress workflow runs both after each change to the code.
.PHONY: test-scale
test-scale: setup-envtest ## Upgrade 1,003 nodes in envtest and check API requests, object sizes and time against budgets
	KUBEBUILDER_ASSETS="$(shell "$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" STRESS_TEST=scale \
		go test ./internal/controller/ -run '^TestUpgradeAtScale$$' -v -count=1 -timeout 40m

.PHONY: test-chaos
test-chaos: setup-envtest ## Upgrade in envtest while API requests fail and the manager restarts, with the race detector (STRESS_SEED replays a run)
	KUBEBUILDER_ASSETS="$(shell "$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" STRESS_TEST=chaos \
		go test -race ./internal/controller/ -run '^TestUpgradeUnderFaults$$' -v -count=1 -timeout 30m

# make test runs each fuzz test on its seed inputs only. This runs every
# one for FUZZ_TIME on inputs the fuzzer generates as well; the Stress
# workflow runs it. An input that fails is written under its package's
# testdata/fuzz, from where go test runs it again.
FUZZ_TIME ?= 2m
.PHONY: test-fuzz
test-fuzz: ## Run every fuzz test for FUZZ_TIME on generated inputs
	@for pkg in $$(go list ./...); do \
		for fuzz in $$(go test -list '^Fuzz' "$$pkg" | grep '^Fuzz'); do \
			echo "Fuzzing $$fuzz in $$pkg for $(FUZZ_TIME)"; \
			go test "$$pkg" -run '^$$' -fuzz "^$$fuzz\$$" -fuzztime $(FUZZ_TIME) || exit 1; \
		done; \
	done

# TODO(user): To use a different vendor for e2e tests, modify the setup under 'tests/e2e'.
# The default setup assumes Kind is pre-installed and builds/loads the Manager Docker image locally.
# kubectl kuberc is disabled by default for test isolation; enable with:
# - KUBECTL_KUBERC=true
KIND_CLUSTER ?= kubernetes-upgrade-operator-test-e2e
# The e2e suite upgrades its cluster for real, from KIND_NODE_IMAGE to
# E2E_TARGET_VERSION (one minor apart, and pinned in pkg/checksums). It
# only ever talks to the cluster through KIND_KUBECONFIG, never the
# current kubectl context.
KIND_NODE_IMAGE ?= kindest/node:v1.37.0
E2E_TARGET_VERSION ?= v1.38.0
KIND_KUBECONFIG ?= $(LOCALBIN)/kind-e2e.kubeconfig
KIND_CONFIG ?= test/e2e/kind-config.yaml

# The cluster name is matched whole: the HA cluster's name starts with the
# single-node one's.
.PHONY: setup-test-e2e
setup-test-e2e: $(LOCALBIN) ## Set up a Kind cluster for e2e tests if it does not exist
	@command -v $(KIND) >/dev/null 2>&1 || { \
		echo "Kind is not installed. Please install Kind manually."; \
		exit 1; \
	}
	@if $(KIND) get clusters | grep -qx "$(KIND_CLUSTER)"; then \
		echo "Kind cluster '$(KIND_CLUSTER)' already exists. Skipping creation."; \
		$(KIND) export kubeconfig --name $(KIND_CLUSTER) --kubeconfig "$(KIND_KUBECONFIG)"; \
	else \
		echo "Creating Kind cluster '$(KIND_CLUSTER)'..."; \
		$(KIND) create cluster --name $(KIND_CLUSTER) --image $(KIND_NODE_IMAGE) \
			--config $(KIND_CONFIG) --kubeconfig "$(KIND_KUBECONFIG)"; \
	fi
	@# kubeadm's SystemVerification preflight reads the kernel config, which
	@# a node container cannot see when the host kernel neither exposes
	@# /proc/config.gz nor has the configs module (Ubuntu's cloud kernels).
	@# Such hosts keep it in /boot, outside the container, so it is copied in.
	@KCONF="/boot/config-$$(uname -r)"; \
	if [ -r "$$KCONF" ]; then \
		for n in $$($(KIND) get nodes --name $(KIND_CLUSTER)); do \
			case "$$n" in *-external-load-balancer) continue ;; esac; \
			$(CONTAINER_TOOL) exec "$$n" mkdir -p /boot && \
			$(CONTAINER_TOOL) cp "$$KCONF" "$$n:$$KCONF" || exit 1; \
		done; \
		echo "Copied $$KCONF into the Kind nodes"; \
	fi

.PHONY: test-e2e
test-e2e: setup-test-e2e manifests generate fmt vet ## Run the e2e tests. Expected an isolated environment using Kind.
	@if [ "$(E2E_LOAD_BALANCER)" = haproxy ]; then \
		CONTAINER_TOOL=$(CONTAINER_TOOL) sh test/e2e/haproxy-lb.sh $(KIND_CLUSTER) $(E2E_HAPROXY_IMAGE); \
	fi
	KUBECONFIG="$(KIND_KUBECONFIG)" KIND=$(KIND) KIND_CLUSTER=$(KIND_CLUSTER) E2E_TARGET_VERSION=$(E2E_TARGET_VERSION) \
		E2E_LOAD_BALANCER=$(E2E_LOAD_BALANCER) E2E_HAPROXY_IMAGE=$(E2E_HAPROXY_IMAGE) \
		E2E_PROVIDER_OVERRIDE=$(E2E_PROVIDER_OVERRIDE) \
		go test -tags=e2e ./test/e2e/ -v -ginkgo.v -timeout 90m
	$(MAKE) cleanup-test-e2e

# The HA cluster's API servers are behind HAProxy set up as
# docs/operating.md says, in place of kind's own load balancer, and its
# nodes are upgraded by the Kubeadm provider; the single-node cluster's
# are left to classification, which makes them Generic.
E2E_HAPROXY_IMAGE ?= haproxy:3.2@sha256:c7c13243c8cc6793365e823506234e8d03857faa12eef4bedc1ae0cfc0da81a8
.PHONY: test-e2e-ha
test-e2e-ha: ## Run the e2e tests against a Kind cluster with three control-plane nodes.
	$(MAKE) test-e2e KIND_CLUSTER=$(KIND_CLUSTER)-ha KIND_CONFIG=test/e2e/kind-config-ha.yaml \
		KIND_KUBECONFIG=$(LOCALBIN)/kind-e2e-ha.kubeconfig E2E_LOAD_BALANCER=haproxy E2E_PROVIDER_OVERRIDE=Kubeadm

# The oldest hop the operator supports, from the oldest version it installs
# on. A cluster there runs the oldest etcd and package repositories the
# upgrade meets, which the newest hop never shows.
E2E_OLDEST_NODE_IMAGE ?= kindest/node:v1.30.13
E2E_OLDEST_TARGET_VERSION ?= v1.31.14
.PHONY: test-e2e-oldest
test-e2e-oldest: ## Run the e2e tests on the oldest upgrade the operator supports.
	$(MAKE) test-e2e KIND_CLUSTER=$(KIND_CLUSTER)-oldest KIND_KUBECONFIG=$(LOCALBIN)/kind-e2e-oldest.kubeconfig \
		KIND_NODE_IMAGE=$(E2E_OLDEST_NODE_IMAGE) E2E_TARGET_VERSION=$(E2E_OLDEST_TARGET_VERSION)

.PHONY: cleanup-test-e2e
cleanup-test-e2e: ## Tear down the Kind cluster used for e2e tests
	@$(KIND) delete cluster --name $(KIND_CLUSTER) --kubeconfig "$(KIND_KUBECONFIG)"

# The distros whose archive upgrade.sh installs kubelet's dependencies from.
# Pinned by digest, as the tests run as root inside them.
EXECUTOR_TEST_IMAGES ?= \
	ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391 \
	debian:12@sha256:1d04200c2ece1d4d75a2a6f8e11ebce7d86a2ae28b34bb2c9cbb3ee9f4953e75
.PHONY: test-executor-deps
test-executor-deps: ## Run upgrade.sh's dependency install against each distro's live archive and forgeries of it (needs network)
	@for img in $(EXECUTOR_TEST_IMAGES); do \
		$(CONTAINER_TOOL) run --rm \
			-v "$(CURDIR)/images/kubeadm-executor/upgrade.sh:/upgrade.sh:ro" \
			-v "$(CURDIR)/test/executor/dependency-install.sh:/dependency-install.sh:ro" \
			"$$img" sh /dependency-install.sh || exit 1; \
	done

# An rpm-based distro, pinned by digest like the images above. The kubelet
# installed in it is the e2e cluster's, and the target the e2e upgrade's.
EXECUTOR_RPM_TEST_IMAGE ?= rockylinux/rockylinux:9@sha256:bb5755f96bec05ff26165e779ec843d7167544be9e50770508f307019a6d05c4
.PHONY: test-executor-rpm
test-executor-rpm: ## Check preflight.sh and upgrade.sh refuse a kubelet installed from an rpm before changing anything (needs network)
	$(CONTAINER_TOOL) run --rm \
		-v "$(CURDIR)/images/kubeadm-executor/upgrade.sh:/upgrade.sh:ro" \
		-v "$(CURDIR)/images/kubeadm-executor/preflight.sh:/preflight.sh:ro" \
		-v "$(CURDIR)/test/executor/rpm-refusal.sh:/rpm-refusal.sh:ro" \
		-e KUBELET_VERSION=$(patsubst kindest/node:%,%,$(KIND_NODE_IMAGE)) -e TARGET_VERSION=$(E2E_TARGET_VERSION) \
		"$(EXECUTOR_RPM_TEST_IMAGE)" sh /rpm-refusal.sh

.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter
	"$(GOLANGCI_LINT)" run

.PHONY: lint-fix
lint-fix: golangci-lint ## Run golangci-lint linter and perform fixes
	"$(GOLANGCI_LINT)" run --fix

.PHONY: lint-config
lint-config: golangci-lint ## Verify golangci-lint linter configuration
	"$(GOLANGCI_LINT)" config verify

.PHONY: vulncheck
vulncheck: govulncheck ## Report known vulnerabilities in dependencies the code actually calls
	"$(GOVULNCHECK)" ./...

# The executor scripts, and the ones the operator embeds in its Jobs, run as
# root on every node being upgraded, so they get
# the same scrutiny as the Go code. Uses a local shellcheck when present,
# otherwise the pinned container image.
SHELL_SCRIPTS ?= $(wildcard images/*/*.sh hack/*.sh test/*/*.sh pkg/provider/*/*.sh)
.PHONY: shellcheck
shellcheck: ## Lint the executor, hack and test shell scripts
	@if command -v shellcheck >/dev/null 2>&1; then \
		shellcheck $(SHELL_SCRIPTS); \
	else \
		$(CONTAINER_TOOL) run --rm -v "$(CURDIR):/mnt:ro" -w /mnt koalaman/shellcheck:$(SHELLCHECK_VERSION) $(SHELL_SCRIPTS); \
	fi

.PHONY: test-alerts
test-alerts: ## Unit-test the alert rules the chart renders (needs helm and promtool; hack/install-tool.sh installs both)
	hack/test-alert-rules.sh

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build manager binary.
	go build -o bin/manager cmd/main.go

.PHONY: run
run: manifests generate fmt vet ## Run a controller from your host.
	EXECUTOR_IMAGE=$(EXECUTOR_IMG) go run ./cmd/main.go --zap-devel

# If you wish to build the manager image targeting other platforms you can use the --platform flag.
# (i.e. docker build --platform linux/arm64). However, you must enable docker buildKit for it.
# More info: https://docs.docker.com/develop/develop-images/build_enhancements/
.PHONY: docker-build
docker-build: ## Build docker image with the manager.
	$(CONTAINER_TOOL) build -t ${IMG} .

.PHONY: docker-push
docker-push: ## Push docker image with the manager.
	$(CONTAINER_TOOL) push ${IMG}

.PHONY: docker-build-executor
docker-build-executor: ## Build docker image with the executor.
	$(CONTAINER_TOOL) build -t ${EXECUTOR_IMG} images/kubeadm-executor

# PLATFORMS defines the target platforms for the manager image be built to provide support to multiple
# architectures. (i.e. make docker-buildx IMG=myregistry/mypoperator:0.0.1). To use this option you need to:
# - be able to use docker buildx. More info: https://docs.docker.com/build/buildx/
# - have enabled BuildKit. More info: https://docs.docker.com/develop/develop-images/build_enhancements/
# - be able to push the image to your registry (i.e. if you do not set a valid value via IMG=<myregistry/image:<tag>> then the export will fail)
# To adequately provide solutions that are compatible with multiple platforms, you should consider using this option.
# The executor fetches kubeadm and the kubelet for amd64 and arm64 only, so
# neither image is built for anything else.
PLATFORMS ?= linux/arm64,linux/amd64
# Writes each image's SBOM attestation. Pinned by digest, as it reads the
# whole image being released.
SBOM_SCANNER ?= docker/buildkit-syft-scanner@sha256:873a7458c3c8ac8e32c7b796c10e1600b07b963d2aa000a72a2d97aaaa2d6315
.PHONY: docker-buildx
docker-buildx: ## Build and push docker image for the manager for cross-platform support
	# copy existing Dockerfile and insert --platform=${BUILDPLATFORM} into Dockerfile.cross, and preserve the original Dockerfile
	sed -e '1 s/\(^FROM\)/FROM --platform=\$$\{BUILDPLATFORM\}/; t' -e ' 1,// s//FROM --platform=\$$\{BUILDPLATFORM\}/' Dockerfile > Dockerfile.cross
	- $(CONTAINER_TOOL) buildx create --name kubernetes-upgrade-operator-builder
	$(CONTAINER_TOOL) buildx use kubernetes-upgrade-operator-builder
	@# Not prefixed with "-": a failed build or push has to fail this target,
	@# or a release is published with no image behind it.
	mkdir -p dist
	$(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) --tag ${IMG} \
		--attest type=provenance,mode=max \
		--attest type=sbom,generator=$(SBOM_SCANNER) \
		--metadata-file dist/image-metadata.json -f Dockerfile.cross .
	- $(CONTAINER_TOOL) buildx rm kubernetes-upgrade-operator-builder
	rm Dockerfile.cross

# The executor image installs packages for each platform it is built for,
# so a cross-platform build needs QEMU (docker/setup-qemu-action in CI).
.PHONY: docker-buildx-executor
docker-buildx-executor: ## Build and push docker image for the executor for cross-platform support
	- $(CONTAINER_TOOL) buildx create --name kubernetes-upgrade-operator-builder
	$(CONTAINER_TOOL) buildx use kubernetes-upgrade-operator-builder
	mkdir -p dist
	$(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) --tag ${EXECUTOR_IMG} \
		--attest type=provenance,mode=max \
		--attest type=sbom,generator=$(SBOM_SCANNER) \
		--metadata-file dist/executor-image-metadata.json images/kubeadm-executor
	- $(CONTAINER_TOOL) buildx rm kubernetes-upgrade-operator-builder

.PHONY: build-installer
build-installer: manifests generate kustomize ## Generate a consolidated YAML with CRDs and deployment.
	mkdir -p dist
	cd config/manager && "$(KUSTOMIZE)" edit set image controller=${IMG}
	"$(KUSTOMIZE)" build config/executor > dist/install.yaml
	echo "---" >> dist/install.yaml
	"$(KUSTOMIZE)" build config/default | $(SET_EXECUTOR_IMAGE) >> dist/install.yaml

##@ Deployment

ifndef ignore-not-found
  ignore-not-found = false
endif

.PHONY: install
install: manifests kustomize ## Install CRDs into the K8s cluster specified in ~/.kube/config.
	@out="$$( "$(KUSTOMIZE)" build config/crd 2>/dev/null || true )"; \
	if [ -n "$$out" ]; then echo "$$out" | "$(KUBECTL)" apply -f -; else echo "No CRDs to install; skipping."; fi

# Deleting the CRDs deletes every upgrade's record with them, and removing
# the manager or the executor namespace strands what it was finishing, so
# both wait for the check the Helm chart's pre-delete hook runs.
.PHONY: check-uninstall
check-uninstall: ## Refuse while removing the operator would strand an upgrade or a running executor Job; force=true skips it.
	@[ "$(force)" = true ] || go run ./cmd --check-uninstall

.PHONY: uninstall
uninstall: manifests kustomize check-uninstall ## Uninstall CRDs from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	@out="$$( "$(KUSTOMIZE)" build config/crd 2>/dev/null || true )"; \
	if [ -n "$$out" ]; then echo "$$out" | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -; else echo "No CRDs to delete; skipping."; fi

.PHONY: deploy
deploy: manifests kustomize ## Deploy controller to the K8s cluster specified in ~/.kube/config.
	cd config/manager && "$(KUSTOMIZE)" edit set image controller=${IMG}
	"$(KUSTOMIZE)" build config/executor | "$(KUBECTL)" apply -f -
	"$(KUSTOMIZE)" build config/default | $(SET_EXECUTOR_IMAGE) | "$(KUBECTL)" apply -f -

.PHONY: undeploy
undeploy: kustomize check-uninstall ## Undeploy controller from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	"$(KUSTOMIZE)" build config/executor | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -
	"$(KUSTOMIZE)" build config/default | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -

##@ Dependencies

## Location to install dependencies to
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p "$(LOCALBIN)"

## Tool Binaries
KUBECTL ?= kubectl
KIND ?= kind
KUSTOMIZE ?= $(LOCALBIN)/kustomize
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
GOLANGCI_LINT = $(LOCALBIN)/golangci-lint
GOVULNCHECK ?= $(LOCALBIN)/govulncheck
KUBEBUILDER ?= $(LOCALBIN)/kubebuilder

## Tool Versions
KUSTOMIZE_VERSION ?= v5.8.1
CONTROLLER_TOOLS_VERSION ?= v0.21.0

#ENVTEST_VERSION is the controller-runtime version to use for setup-envtest, derived from go.mod
ENVTEST_VERSION ?= $(shell v='$(call gomodver,sigs.k8s.io/controller-runtime)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_VERSION manually (controller-runtime replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v")

#ENVTEST_K8S_VERSION is the version of Kubernetes to use for setting up ENVTEST binaries (i.e. 1.31)
ENVTEST_K8S_VERSION ?= $(shell v='$(call gomodver,k8s.io/api)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_K8S_VERSION manually (k8s.io/api replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v" | sed -E 's/^v?[0-9]+\.([0-9]+).*/1.\1/')

GOLANGCI_LINT_VERSION ?= v2.15.0
GOVULNCHECK_VERSION ?= v1.10.0
SHELLCHECK_VERSION ?= v0.11.0
# The version in PROJECT (cliVersion), which kubebuilder rewrites to its own.
KUBEBUILDER_VERSION ?= v4.15.0
.PHONY: kustomize
kustomize: $(KUSTOMIZE) ## Download kustomize locally if necessary.
$(KUSTOMIZE): $(LOCALBIN)
	$(call go-install-tool,$(KUSTOMIZE),sigs.k8s.io/kustomize/kustomize/v5,$(KUSTOMIZE_VERSION))

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: setup-envtest
setup-envtest: envtest ## Download the binaries required for ENVTEST in the local bin directory.
	@echo "Setting up envtest binaries for Kubernetes version $(ENVTEST_K8S_VERSION)..."
	@"$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path || { \
		echo "Error: Failed to set up envtest binaries for version $(ENVTEST_K8S_VERSION)."; \
		exit 1; \
	}

.PHONY: envtest
envtest: $(ENVTEST) ## Download setup-envtest locally if necessary.
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: govulncheck
govulncheck: $(GOVULNCHECK) ## Download govulncheck locally if necessary.
$(GOVULNCHECK): $(LOCALBIN)
	$(call go-install-tool,$(GOVULNCHECK),golang.org/x/vuln/cmd/govulncheck,$(GOVULNCHECK_VERSION))

.PHONY: kubebuilder
kubebuilder: $(KUBEBUILDER) ## Download kubebuilder locally if necessary.
$(KUBEBUILDER): $(LOCALBIN)
	$(call go-install-tool,$(KUBEBUILDER),sigs.k8s.io/kubebuilder/v4,$(KUBEBUILDER_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))
	@test -f .custom-gcl.yml && { \
		echo "Building custom golangci-lint with plugins..." && \
		$(GOLANGCI_LINT) custom --destination $(LOCALBIN) --name golangci-lint-custom && \
		mv -f $(LOCALBIN)/golangci-lint-custom $(GOLANGCI_LINT); \
	} || true

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
@[ -f "$(1)-$(3)" ] && [ "$$(readlink -- "$(1)" 2>/dev/null)" = "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
rm -f "$(1)" ;\
GOBIN="$(LOCALBIN)" go install $${package} ;\
mv "$(LOCALBIN)/$$(basename "$(1)")" "$(1)-$(3)" ;\
} ;\
ln -sf "$$(realpath "$(1)-$(3)")" "$(1)"
endef

define gomodver
$(shell go list -m -f '{{if .Replace}}{{.Replace.Version}}{{else}}{{.Version}}{{end}}' $(1) 2>/dev/null)
endef

##@ Helm Deployment

## GNU sed, which helm-generate's in-place edits need: gsed where it is
## installed under that name, as by Homebrew on macOS, else sed.
GNU_SED ?= $(shell command -v gsed 2>/dev/null || echo sed)
## Helm binary to use for deploying the chart, built at HELM_VERSION
HELM ?= $(LOCALBIN)/helm
HELM_VERSION ?= v4.3.3
## Namespace to deploy the Helm release
HELM_NAMESPACE ?= kubernetes-upgrade-operator-system
## Name of the Helm release
HELM_RELEASE ?= kubernetes-upgrade-operator
## Path to the Helm chart directory
HELM_CHART_DIR ?= charts/chart
## Additional arguments to pass to helm commands
HELM_EXTRA_ARGS ?=

.PHONY: helm-generate
helm-generate: manifests generate kubebuilder ## Regenerate the Helm chart in charts/ from config/, then reapply what the chart adds. Manifests Drift CI fails when the committed chart differs from this.
	@$(GNU_SED) --version 2>/dev/null | grep -q 'GNU sed' || { \
		echo "helm-generate needs GNU sed: install it (on macOS, brew install gnu-sed) or set GNU_SED" >&2; exit 1; }
	@# The plugin runs make build-installer, which pins IMG into
	@# config/manager/kustomization.yaml. That file is put back as it was.
	@cp config/manager/kustomization.yaml "$(LOCALBIN)/kustomization.yaml.keep"
	@"$(KUBEBUILDER)" edit --plugins=helm/v2-alpha --output-dir=charts --force; \
		s=$$?; mv "$(LOCALBIN)/kustomization.yaml.keep" config/manager/kustomization.yaml; exit $$s
	@# The plugin writes a workflow for a chart in dist/, whatever the output
	@# directory. helm-chart-test.yml is the one this chart is tested by.
	rm -f .github/workflows/test-chart.yml
	@# manager.replicas: the plugin writes 1 whatever the Deployment sets.
	$(GNU_SED) -i "s|^  replicas: [0-9]*$$|  replicas: $$(awk '/^  replicas:/ {print $$2; exit}' config/manager/manager.yaml)|" charts/chart/values.yaml
	@# manager.image: the plugin's "controller" cannot be pulled. A release
	@# packages the chart at its own version and tags the images
	@# v<version>; the chart in the repository is 0.0.0-dev and takes latest.
	$(GNU_SED) -i 's|^    repository: controller$$|    repository: ghcr.io/ningendo7/kubernetes-upgrade-operator|' charts/chart/values.yaml
	$(GNU_SED) -i 's@## Image tag (defaults to Chart.appVersion if not set)@## Image tag (defaults to v<Chart.appVersion>; latest for the chart in the repository, 0.0.0-dev)@' charts/chart/values.yaml
	$(GNU_SED) -i 's@^        image: "{{ .Values.manager.image.repository }}.*$$@        image: {{ include "kubernetes-upgrade-operator.managerImage" . | quote }}@' charts/chart/templates/manager/manager.yaml
	@# manager.image.digest: a release sets it to the image it built (see
	@# templates/_images.tpl).
	$(GNU_SED) -i '/^    # tag: ""$$/r hack/helm/values-manager-digest.yaml' charts/chart/values.yaml
	@# EXECUTOR_IMAGE: from executor.image, at the manager's tag unless one
	@# is set, so a release never pairs its manager with another release's
	@# executor. It is always set, so env is never empty.
	$(GNU_SED) -i '/^    - name: EXECUTOR_IMAGE$$/,+1d' charts/chart/values.yaml
	$(GNU_SED) -i '/^        env:$$/r hack/helm/manager-executor-env.yaml' charts/chart/templates/manager/manager.yaml
	$(GNU_SED) -i '/^          \[\]$$/d' charts/chart/templates/manager/manager.yaml
	cat hack/helm/values-executor.yaml >> charts/chart/values.yaml
	@# rbac.namespaced: a Role in the release namespace cannot work, as the
	@# operator watches nodes and two cluster-scoped kinds. The value is
	@# dropped; templates/validate.yaml fails a release that sets it.
	$(GNU_SED) -i '/^  ## RBAC resource scope$$/,/^$$/d' charts/chart/values.yaml
	@# Alerts and dashboard: the plugin knows the ServiceMonitor but not
	@# these. Their templates read copies of the files in config/, so the
	@# chart and the kustomize install ship the same ones.
	mkdir -p charts/chart/files
	cp config/prometheus/alerts.yaml config/grafana/dashboard.json charts/chart/files/
	$(GNU_SED) -i -e '/^prometheus:$$/,/^$$/{' -e '/^  enabled: false$$/r hack/helm/values-prometheus.yaml' -e '}' charts/chart/values.yaml
	cat hack/helm/values-grafana.yaml >> charts/chart/values.yaml
	$(GNU_SED) -i '/^    control-plane: controller-manager$$/r hack/helm/monitor-labels.yaml' charts/chart/templates/prometheus/controller-manager-metrics-monitor.yaml
	@# certManager.enabled: the plugin only wires cert-manager when
	@# config/default enables it, which would make it a requirement of the
	@# kustomize install. The chart adds the Issuer and Certificate
	@# (templates/cert-manager) and mounts the certificate here. The
	@# ServiceMonitor needs only the CA, not the server's key.
	$(GNU_SED) -i -e '/^## Required for webhook certificates and metrics endpoint certificates.$$/r hack/helm/values-cert-manager.yaml' -e '//d' charts/chart/values.yaml
	$(GNU_SED) -i '/^        - --health-probe-bind-address=:8081$$/r hack/helm/manager-metrics-cert-arg.yaml' charts/chart/templates/manager/manager.yaml
	$(GNU_SED) -i '/^        volumeMounts:$$/r hack/helm/manager-metrics-cert-mount.yaml' charts/chart/templates/manager/manager.yaml
	$(GNU_SED) -i -e '/^        \[\]$$/d' -e '/^      volumes:$$/r hack/helm/manager-metrics-cert-volume.yaml' charts/chart/templates/manager/manager.yaml
	$(GNU_SED) -i '/^      cert:$$/,/^        key: tls.key$$/d' charts/chart/templates/prometheus/controller-manager-metrics-monitor.yaml

# Built with go install like the other tools, so the Go checksum database
# verifies the source of the pinned version.
.PHONY: install-helm
install-helm: $(HELM) ## Build Helm at HELM_VERSION locally if necessary.
$(HELM): $(LOCALBIN)
	$(call go-install-tool,$(HELM),helm.sh/helm/v4/cmd/helm,$(HELM_VERSION))

.PHONY: helm-deploy
helm-deploy: install-helm ## Deploy manager to the K8s cluster via Helm. Specify an image with IMG.
	$(KUBECTL) create namespace $(HELM_NAMESPACE) --dry-run=client -o yaml | $(KUBECTL) apply -f -
	$(KUBECTL) label namespace $(HELM_NAMESPACE) pod-security.kubernetes.io/enforce=restricted --overwrite
	$(HELM) upgrade --install $(HELM_RELEASE) $(HELM_CHART_DIR) \
		--namespace $(HELM_NAMESPACE) \
		--set manager.image.repository=$${IMG%:*} \
		--set manager.image.tag=$${IMG##*:} \
		--wait \
		--timeout 5m \
		$(HELM_EXTRA_ARGS)

.PHONY: helm-uninstall
helm-uninstall: install-helm ## Uninstall the Helm release from the K8s cluster.
	$(HELM) uninstall $(HELM_RELEASE) --namespace $(HELM_NAMESPACE)

.PHONY: helm-status
helm-status: install-helm ## Show Helm release status.
	$(HELM) status $(HELM_RELEASE) --namespace $(HELM_NAMESPACE)

.PHONY: helm-history
helm-history: install-helm ## Show Helm release history.
	$(HELM) history $(HELM_RELEASE) --namespace $(HELM_NAMESPACE)

.PHONY: helm-rollback
helm-rollback: install-helm ## Rollback to previous Helm release.
	$(HELM) rollback $(HELM_RELEASE) --namespace $(HELM_NAMESPACE)
