ARG KAFKA_IMAGE=apache/kafka:4.1.1
FROM ${KAFKA_IMAGE} AS kafka
FROM python:3.11-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jdk-headless openssh-server sudo procps psmisc net-tools \
    netcat-openbsd iproute2 iputils-ping rsync curl build-essential libffi-dev git \
    && rm -rf /var/lib/apt/lists/*

COPY --from=kafka /opt/kafka /opt/kafka-dev
RUN pip install --no-cache-dir ducktape==0.12.0 requests==2.31.0 \
    psutil==5.7.2 pytest==8.3.3 mock==5.1.0

# Ducktape expects an SSH-accessible, unprivileged user on each worker.
# These keys are only for disposable containers on the isolated run network.
RUN useradd -m -s /bin/bash ducker \
    && mkdir -p /run/sshd /home/ducker/.ssh \
    && ssh-keygen -q -t rsa -N '' -f /home/ducker/.ssh/id_rsa \
    && cp /home/ducker/.ssh/id_rsa.pub /home/ducker/.ssh/authorized_keys \
    && printf 'Host *\n  StrictHostKeyChecking no\n  UserKnownHostsFile /dev/null\n' > /home/ducker/.ssh/config \
    && printf 'KAFKA_HEAP_OPTS=-Xms256m -Xmx512m -XX:ActiveProcessorCount=2\n' > /home/ducker/.ssh/environment \
    && chmod 700 /home/ducker/.ssh \
    && chmod 600 /home/ducker/.ssh/id_rsa /home/ducker/.ssh/authorized_keys \
    && echo 'PermitUserEnvironment yes' >> /etc/ssh/sshd_config \
    && echo 'ducker ALL=(ALL) NOPASSWD: ALL' > /etc/sudoers.d/ducker \
    && chown -R ducker:ducker /home/ducker /mnt /opt/kafka-dev \
    && ssh-keygen -A

# The host creates this archive with git archive at a recorded commit.
ADD aiokafka.tar /tmp/aiokafka/
RUN pip install --no-cache-dir /tmp/aiokafka && rm -rf /tmp/aiokafka

ENV PYTHONPATH=/suite/tests
CMD ["/usr/sbin/sshd", "-D", "-e"]
