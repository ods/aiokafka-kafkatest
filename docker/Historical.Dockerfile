ARG BASE_IMAGE
FROM ${BASE_IMAGE}

ARG HISTORICAL_DISTRIBUTION
ARG HISTORICAL_VERSION
ADD --chown=ducker:ducker kafka.tgz /opt/
RUN ln -s "/opt/${HISTORICAL_DISTRIBUTION}" "/opt/kafka-${HISTORICAL_VERSION}" \
    && test -x "/opt/kafka-${HISTORICAL_VERSION}/bin/kafka-server-start.sh"
