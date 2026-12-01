# The demo's self-hosted GitHub runner: the upstream runner image plus the k3d and kubectl that
# e2e.yml uses to recreate the cluster through the host's Docker. Versions and checksums are pinned.
FROM myoung34/github-runner@sha256:b400c0ea0f789971550cbae84a36baddd2c9e99bf93b74107243bc10a4f6e3e5
ARG K3D_VERSION=v5.9.0
ARG K3D_SHA256=06d8f25bc3a971c4eb29e0ff08429b180402db0f4dec838c9eac427e296800a0
ARG KUBECTL_VERSION=v1.37.2
ARG KUBECTL_SHA256=c04487523e7aa7d1493f7808174c899db93d7a9cf57531420cd76b9bd415f8f4
RUN curl -fsSLo /usr/local/bin/k3d "https://github.com/k3d-io/k3d/releases/download/${K3D_VERSION}/k3d-linux-amd64" \
 && echo "${K3D_SHA256}  /usr/local/bin/k3d" | sha256sum -c - \
 && curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl" \
 && echo "${KUBECTL_SHA256}  /usr/local/bin/kubectl" | sha256sum -c - \
 && chmod 755 /usr/local/bin/k3d /usr/local/bin/kubectl
