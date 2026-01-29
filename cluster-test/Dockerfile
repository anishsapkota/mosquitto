FROM debian:bookworm-slim AS builder

RUN apt-get update && apt-get install -y \
    build-essential \
    cmake \
    libssl-dev \
    libcjson-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /mosquitto
COPY . .

RUN rm -rf build && mkdir build && cd build && \
    cmake .. \
        -DWITH_CLUSTER=ON \
        -DWITH_TLS=ON \
        -DWITH_CJSON=ON \
        -DDOCUMENTATION=OFF \
        -DCMAKE_BUILD_TYPE=Release && \
    make -j$(nproc)

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    libssl3 \
    libcjson1 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /mosquitto/build/src/mosquitto /usr/local/bin/
COPY --from=builder /mosquitto/build/lib/libmosquitto.so* /usr/local/lib/
RUN ldconfig

RUN mkdir -p /var/lib/mosquitto /etc/mosquitto
RUN useradd -r -s /bin/false mosquitto && \
    chown -R mosquitto:mosquitto /var/lib/mosquitto

EXPOSE 1883 1884

CMD ["mosquitto", "-c", "/etc/mosquitto/mosquitto.conf"]
