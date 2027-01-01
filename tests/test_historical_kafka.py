"""Historical distribution cache and checksum validation without network access."""

import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from historical_kafka import checksum_sha512, historical_distribution, prepare_distribution


class HistoricalKafkaTest(unittest.TestCase):
    def test_release_checksum_and_verified_cache(self):
        payload = b"historical archive fixture"
        digest = hashlib.sha512(payload).hexdigest()
        grouped = " ".join(digest[index:index + 8] for index in range(0, len(digest), 8))
        self.assertEqual(digest, checksum_sha512(f"kafka_2.12-3.3.2.tgz: {grouped}\n"))
        self.assertEqual(digest, checksum_sha512(f"{digest}  kafka_2.12-3.3.2.tgz\n"))
        self.assertEqual("kafka_2.13-4.0.0", historical_distribution("4.0.0"))

        def fake_download(url, destination):
            destination.write_bytes(digest.encode() if url.endswith(".sha512") else payload)

        with tempfile.TemporaryDirectory() as tmp, patch("historical_kafka.download", side_effect=fake_download) as download:
            cache, provenance = prepare_distribution(Path(tmp), "3.3.2")
            self.assertEqual(digest, provenance["sha512"])
            self.assertEqual(2, download.call_count)
            prepare_distribution(Path(tmp), "3.3.2")
            self.assertEqual(2, download.call_count)
            (cache / "kafka.tgz").write_bytes(b"corrupt")
            with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                prepare_distribution(Path(tmp), "3.3.2")
