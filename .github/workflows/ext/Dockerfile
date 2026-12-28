FROM ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd

# Use default answers for package setup prompts
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-25-jdk-headless maven \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

COPY LICENSE /workspace
COPY license-header /workspace
COPY pom.xml /workspace
COPY bmq-sdk /workspace/bmq-sdk
COPY bmq-examples /workspace/bmq-examples

RUN mvn --batch-mode clean -Dmaven.test.skip=true -Dspotbugs.skip=true install
