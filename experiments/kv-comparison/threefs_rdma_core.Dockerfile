# Replaces the userspace verbs of a 3FS image (`BASE`) by rdma-core 64.1.
#
# Ubuntu 24.04 ships rdma-core 50, whose irdma provider cannot open the Intel
# E2000 (GEN3) device of GCP's z4m machines: the kernel refuses a userspace that
# does not announce the GEN3 work request format (rdma-core 971d28ee, first
# released in v64.0; the guest image's 57.0-ciq has it backported). Licence:
# GPL-2.0 or OpenIB.org BSD.
ARG BASE
FROM 3fs-build-env:20e7166 AS rdma-core
RUN apt-get update && apt-get install -y --no-install-recommends \
        curl ca-certificates cmake ninja-build pkg-config gcc libnl-3-dev libnl-route-3-dev
RUN curl -fsSL -o /tmp/rdma-core.tar.gz \
        https://github.com/linux-rdma/rdma-core/releases/download/v64.1/rdma-core-64.1.tar.gz \
    && echo "24346c8a3abc24d4860227c92a1a1be2b63110766c491fd6403ba3cf7531fbe0  /tmp/rdma-core.tar.gz" | sha256sum -c \
    && tar -C /tmp -xzf /tmp/rdma-core.tar.gz \
    && cmake -S /tmp/rdma-core-64.1 -B /tmp/build -GNinja -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX=/usr -DCMAKE_INSTALL_LIBDIR=lib/x86_64-linux-gnu -DCMAKE_INSTALL_SYSCONFDIR=/etc \
        -DNO_MAN_PAGES=1 -DNO_PYVERBS=1 \
    && DESTDIR=/out cmake --build /tmp/build --target install

FROM ${BASE}
# Providers and libibverbs share a private interface: the old ones must go.
RUN rm -rf /usr/lib/x86_64-linux-gnu/libibverbs /etc/libibverbs.d
COPY --from=rdma-core /out/usr/lib/x86_64-linux-gnu/ /usr/lib/x86_64-linux-gnu/
COPY --from=rdma-core /out/etc/libibverbs.d/ /etc/libibverbs.d/
COPY --from=rdma-core /out/usr/bin/ibv_devinfo /out/usr/bin/ibv_devices /usr/bin/
RUN ldconfig
