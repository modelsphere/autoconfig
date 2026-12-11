# autoconfig —— kubebuilder/operator-sdk 风格 Makefile。
# 工具用 `go run ...@version`(无需装二进制;仅开发时联网拉,不进 CI/镜像)。生成物提交进 repo,CI 只编译。

IMG        ?= 4pdosc/autoconfig:latest
RELOAD_IMG ?= 4pdosc/autoconfig-reload:latest

# The Dockerfiles' GO_BASE / RUNTIME_BASE / GOPROXY args default to public sources
# (Docker Hub, proxy.golang.org). Behind a registry mirror or a Go proxy, override them:
#   make docker-build BUILD_ARGS="--build-arg GO_BASE=<mirror>/golang:1.23.3-alpine3.20 \
#     --build-arg RUNTIME_BASE=<mirror>/python:3.12-alpine --build-arg GOPROXY=<goproxy>,direct"
BUILD_ARGS ?=

CONTROLLER_GEN_VERSION ?= v0.16.4
KUSTOMIZE_VERSION      ?= v5.4.3
CONTROLLER_GEN = go run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION)
KUSTOMIZE      = go run sigs.k8s.io/kustomize/kustomize/v5@$(KUSTOMIZE_VERSION)

.PHONY: all
all: build

##@ 代码生成(改了 api/ 类型或 controller 的 +kubebuilder marker 后跑,再提交生成物)

.PHONY: manifests
manifests: ## Generate the CRDs and RBAC from the markers into config/ (the single source).
	@# crd 只扫 ./api/v1alpha1 —— 【不能用 ./api/...】:api/inference/v1alpha1 是别人的 CRD
	@# (LLMSLORequirement)的只读类型,我们不拥有它、不该发布它的 CRD;扫进来会产出一份
	@# group/kind 全空的 config/crd/bases/_.yaml 垃圾文件。
	$(CONTROLLER_GEN) crd paths=./api/v1alpha1 output:crd:artifacts:config=config/crd/bases
	$(CONTROLLER_GEN) rbac:roleName=manager-role paths=./... output:rbac:artifacts:config=config/rbac
	@# The Helm chart lives in modelsphere/helm-charts (charts/autoconfig). A release copies
	@# config/crd/bases/routing.modelsphere.dev_*.yaml into its crds/ and the rules block of
	@# config/rbac/role.yaml into its files/controller-rules.yaml (see README, Release).
	@# helm does NOT upgrade crds/ on `helm upgrade`: a field added here needs
	@# `kubectl apply --server-side` on the cluster as a separate release step.

.PHONY: generate
generate: ## 生成 deepcopy(zz_generated.deepcopy.go)。
	$(CONTROLLER_GEN) object paths=./api/...

##@ 开发

.PHONY: fmt
fmt: ; go fmt ./...
.PHONY: vet
vet: ; go vet ./...
.PHONY: test
test: manifests generate fmt vet ## 生成 + 静态检查 + 单测。
	go test ./...

##@ 构建(module 模式,依赖走 goproxy;与 CI 的 docker build 同源)。本机 goproxy 不通时设 GOPROXY=https://mirrors.tencent.com/go/,direct

.PHONY: build
build: ## 交叉编译两个二进制到 bin/。
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -ldflags="-s -w" -o bin/autoconfig ./cmd
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -ldflags="-s -w" -o bin/reload ./cmd/reload

.PHONY: docker-build
docker-build: ## 构建 controller + reload 两个镜像。
	docker build $(BUILD_ARGS) -t $(IMG) .
	docker build $(BUILD_ARGS) -f Dockerfile.reload -t $(RELOAD_IMG) .

##@ 部署(kustomize 路径;生产推荐 Helm: modelsphere/helm-charts 的 charts/autoconfig)

.PHONY: install
install: manifests ## 只装 CRD。
	$(KUSTOMIZE) build config/crd | kubectl apply -f -
.PHONY: uninstall
uninstall: ## 卸 CRD。
	$(KUSTOMIZE) build config/crd | kubectl delete --ignore-not-found -f -
.PHONY: deploy
deploy: manifests ## 装 CRD + RBAC + controller。
	$(KUSTOMIZE) build config/default | kubectl apply -f -
.PHONY: undeploy
undeploy: ## 卸载。
	$(KUSTOMIZE) build config/default | kubectl delete --ignore-not-found -f -
