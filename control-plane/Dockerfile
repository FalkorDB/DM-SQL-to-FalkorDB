# syntax=docker/dockerfile:1.7

FROM node:22-bookworm AS ui-build
WORKDIR /src/control-plane/ui
COPY control-plane/ui/package.json control-plane/ui/package-lock.json ./
RUN npm ci
COPY control-plane/ui/ ./
RUN npm run build

FROM rust:1.96-bookworm AS server-build
WORKDIR /src
COPY . ./
RUN cargo build --manifest-path control-plane/server/Cargo.toml --release
# Stage only the files the control plane reads at runtime: every tool.manifest.json
# (discovered by walking CONTROL_PLANE_REPO_ROOT) and the Cargo.toml it points to via
# `manifestPath` (used to infer the runner binary name). Shipping the whole source tree
# and its build artifacts (target/) bloated the image and exposed source code.
RUN set -eu; \
    mkdir -p /out/repo; \
    find . -maxdepth 4 -name tool.manifest.json -not -path '*/target/*' | while read -r manifest; do \
      cp --parents "${manifest}" /out/repo/; \
      for cargo_toml in $(sed -n 's/.*"manifestPath"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "${manifest}"); do \
        cp --parents "${cargo_toml}" /out/repo/; \
      done; \
    done; \
    test -n "$(find /out/repo -name tool.manifest.json)"; \
    mkdir -p /out/data-dir/runs /out/data-dir/configs

# Build kubectl from source instead of downloading the upstream release binary.
# The upstream binary is built against whatever Go toolchain and Go module
# versions the Kubernetes release pinned, which lag behind security fixes
# (stdlib, golang.org/x/net, golang.org/x/text). Building it here lets us use a
# patched toolchain and patched modules on top of the same release tag.
#
# When bumping these, keep in mind:
#   - The golang image tag must be a Go release that includes the stdlib
#     security fixes. GOTOOLCHAIN=local makes the build fail instead of
#     silently downloading a different toolchain if the kubectl release
#     requires a newer one.
#   - golang.org/x/net v0.64.0 itself requires golang.org/x/text >= v0.44.0, so
#     the two module pins must be bumped together.
FROM golang:1.26.12-bookworm AS kubectl-build
ARG KUBECTL_VERSION=v1.36.6
ARG GOLANG_X_NET_VERSION=v0.64.0
ARG GOLANG_X_TEXT_VERSION=v0.44.0
WORKDIR /src
RUN git clone --depth 1 --branch "${KUBECTL_VERSION}" https://github.com/kubernetes/kubernetes.git .
# The Kubernetes repository ships a go.work file; workspace mode does not allow
# -mod=mod, so it is disabled and the root go.mod (with its staging replaces)
# is used directly.
ENV GOTOOLCHAIN=local GOWORK=off GOFLAGS=-mod=mod CGO_ENABLED=0
RUN go get "golang.org/x/net@${GOLANG_X_NET_VERSION}" "golang.org/x/text@${GOLANG_X_TEXT_VERSION}" \
    && go build -trimpath \
        -ldflags "-s -w -X k8s.io/component-base/version.gitVersion=${KUBECTL_VERSION} -X k8s.io/component-base/version.gitTreeState=clean" \
        -o /out/kubectl ./cmd/kubectl

# Use Debian security updates immediately rather than waiting for a Distroless
# rebuild. libgcc-s1 supplies Rust's unwind library from the runtime repository.
# Keep installed packages minimal and strip setuid/setgid bits; the application
# still runs with a numeric non-root UID/GID and root-owned binaries/assets.
FROM debian:bookworm-slim AS runtime-base
# Fail closed if the selected mirror lacks the glibc or CVE-2026-150246 shadow fixes.
RUN apt-get update \
    && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends ca-certificates tzdata libgcc-s1 \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' libc6)" ge '2.36-9+deb12u15' \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' login)" ge '1:4.13.1+dfsg1-0+deb12u1' \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' passwd)" ge '1:4.13.1+dfsg1-0+deb12u1' \
    && rm -rf /var/lib/apt/lists/* \
    && find / -xdev -perm /6000 -type f -exec chmod a-s {} +

FROM runtime-base AS runtime

# Binaries and static assets are owned by root and not writable by the runtime user.
COPY --from=kubectl-build --chown=0:0 --chmod=0755 /out/kubectl /usr/local/bin/kubectl
COPY --from=server-build --chown=0:0 --chmod=0755 /src/control-plane/server/target/release/falkordb-migrate-control-plane /usr/local/bin/falkordb-migrate-control-plane
COPY --from=server-build --chown=0:0 /out/repo /opt/falkordb/repo
COPY --from=ui-build --chown=0:0 /src/control-plane/ui/dist /opt/falkordb/repo/control-plane/ui/dist
# Only the data directory is writable by the runtime user.
COPY --from=server-build --chown=10001:10001 --chmod=0750 /out/data-dir /var/lib/falkordb-control-plane

WORKDIR /opt/falkordb

ENV CONTROL_PLANE_REPO_ROOT=/opt/falkordb/repo
ENV CONTROL_PLANE_UI_DIST=/opt/falkordb/repo/control-plane/ui/dist
ENV CONTROL_PLANE_DATA_DIR=/var/lib/falkordb-control-plane
ENV CONTROL_PLANE_EXECUTION_BACKEND=kubernetes
ENV CONTROL_PLANE_BIND=0.0.0.0:3003
# kubectl writes its discovery/HTTP cache under $HOME/.kube; point HOME at /tmp so the
# container works with a read-only root filesystem (mount an emptyDir at /tmp).
ENV HOME=/tmp

USER 10001:10001
EXPOSE 3003

ENTRYPOINT ["/usr/local/bin/falkordb-migrate-control-plane"]
