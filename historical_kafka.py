"""Cache verified Apache Kafka distributions and layer one onto a worker image."""

import hashlib
from pathlib import Path
import re
import subprocess
import tempfile


# Match the Scala artifacts selected by Kafka 4.1.1's own system-test Dockerfile.
HISTORICAL_VERSIONS = ("4.0.0", "3.9.1", "3.8.1", "3.7.2", "3.6.2", "3.5.2", "3.4.1", "3.3.2")


def historical_distribution(version):
    if version not in HISTORICAL_VERSIONS:
        raise ValueError(f"Unreviewed historical Kafka version: {version}")
    scala = "2.13" if version == "4.0.0" else "2.12"
    return f"kafka_{scala}-{version}"


def checksum_sha512(contents):
    """Accept Apache's GPG grouped digest or a conventional SHA-512 checksum."""
    if ":" in contents:
        grouped = "".join(contents.split(":", 1)[1].split())
        if re.fullmatch(r"[0-9a-fA-F]{128}", grouped):
            return grouped.lower()
    matches = re.findall(r"(?<![0-9a-fA-F])(?:[0-9a-fA-F]{128}|(?:[0-9a-fA-F]{8}\s+){15}[0-9a-fA-F]{8})(?![0-9a-fA-F])",
                         contents)
    if len(matches) != 1:
        raise ValueError("Expected one SHA-512 digest in the Kafka release checksum")
    return "".join(matches[0].split()).lower()


def archive_sha512(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha512").hexdigest()


def download(url, destination):
    subprocess.run(["curl", "--fail", "--location", "--silent", "--show-error", "--retry", "3",
                    "--connect-timeout", "20", "--max-time", "600", "--output", str(destination), url],
                   check=True, timeout=1800)


def prepare_distribution(cache_root, version):
    distribution = historical_distribution(version)
    url = f"https://archive.apache.org/dist/kafka/{version}/{distribution}.tgz"
    cache = cache_root / version
    cache.mkdir(parents=True, exist_ok=True)
    archive = cache / "kafka.tgz"
    checksum = cache / "kafka.tgz.sha512"
    if not archive.exists() or not checksum.exists():
        with tempfile.TemporaryDirectory(dir=cache, prefix="download-") as temp:
            temp = Path(temp)
            downloaded = temp / archive.name
            downloaded_checksum = temp / checksum.name
            print(f"Downloading historical Kafka {version} from {url}", flush=True)
            download(url + ".sha512", downloaded_checksum)
            expected = checksum_sha512(downloaded_checksum.read_text())
            download(url, downloaded)
            if archive_sha512(downloaded) != expected:
                raise ValueError(f"Historical Kafka {version} archive checksum mismatch")
            downloaded_checksum.replace(checksum)
            downloaded.replace(archive)
    expected = checksum_sha512(checksum.read_text())
    if archive_sha512(archive) != expected:
        raise ValueError(f"Cached historical Kafka {version} archive checksum mismatch: {archive}")
    return cache, {"version": version, "distribution": distribution, "url": url, "sha512": expected}


def build_historical_image(docker, base_image, cache_root, version, dockerfile, result_root):
    cache, provenance = prepare_distribution(cache_root, version)
    base_id = docker.output("image", "inspect", "--format", "{{.Id}}", base_image)
    dockerfile_hash = hashlib.sha256(dockerfile.read_bytes()).hexdigest()
    label = hashlib.sha256(f"{base_id}:{provenance['sha512']}:{dockerfile_hash}".encode()).hexdigest()[:16]
    image = f"aiokafka-kafkatest-historical:{version}-{label}"
    print(f"Building historical worker image for Kafka {version}", flush=True)
    with (result_root / f"historical-{version}-build.log").open("w") as log:
        docker.checked("build", "--progress=plain", "-f", str(dockerfile),
                       "--build-arg", f"BASE_IMAGE={base_image}",
                       "--build-arg", f"HISTORICAL_DISTRIBUTION={provenance['distribution']}",
                       "--build-arg", f"HISTORICAL_VERSION={version}", "-t", image, str(cache),
                       stdout=log, stderr=subprocess.STDOUT, timeout=1200)
    provenance["worker_image_id"] = docker.output("image", "inspect", "--format", "{{.Id}}", image)
    return image, provenance
