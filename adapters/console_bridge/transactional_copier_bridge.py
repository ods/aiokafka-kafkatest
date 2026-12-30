"""Substitute the copier executable while retaining Ducktape's service."""

from ducktape.cluster.remoteaccount import RemoteCommandError
from kafkatest.services.transactional_message_copier import TransactionalMessageCopier


original_start_cmd = TransactionalMessageCopier.start_cmd


def start_cmd(self, node, idx):
    if self.group_mode or self.use_group_metadata or self.security_config.security_protocol != "PLAINTEXT":
        raise ValueError("The aiokafka copier supports plaintext assigned partitions and group-ID offset commits")
    command = original_start_cmd(self, node, idx)
    executable = self.path.script("kafka-run-class.sh", node) + " org.apache.kafka.tools.TransactionalMessageCopier"
    if command.count(executable) != 1:
        raise ValueError("Unexpected upstream transactional copier command")
    replacement = "python3 -u /adapters/transactional_message_copier.py --event-log /home/ducker/aiokafka-transactional_copier-events.jsonl"
    return command.replace(executable, replacement, 1)


def pids(self, node):
    try:
        return [int(pid) for pid in node.account.ssh_capture(
            "pgrep -f '^python3 -u /adapters/transactional_message_copier[.]py '", allow_fail=True)]
    except (RemoteCommandError, ValueError) as exc:
        self.logger.error("Could not list aiokafka copier pids: %s", exc)
        return []


TransactionalMessageCopier.start_cmd = start_cmd
TransactionalMessageCopier.pids = pids
