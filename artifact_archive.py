"""Verified per-case Ducktape archives and streaming evidence access."""

import codecs
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import time

ZSTD = "zstd"


def evidence_files(case, filename):
    """Yield paths and text streams from live logs or a retained case archive."""
    archive = case / 'ducktape.tar.zst'
    if not archive.exists():
        for path in sorted((case / 'ducktape').glob('**/' + filename)):
            if any((case / parent).is_symlink() for parent in path.relative_to(case).parents):
                continue
            with path.open(errors='replace') as source:
                yield path, source
        return
    process = subprocess.Popen([ZSTD, '-q', '-d', '-c', str(archive)], stdout=subprocess.PIPE)
    try:
        with tarfile.open(fileobj=process.stdout, mode='r|') as tar:
            for member in tar:
                if member.isfile() and Path(member.name).name == filename:
                    yield case / member.name, codecs.getreader('utf-8')(tar.extractfile(member), errors='replace')
        process.stdout.close()
        if process.wait() != 0:
            raise RuntimeError(f'Cannot decompress {archive}')
    finally:
        process.stdout.close()
        if process.poll() is None:
            process.kill()
            process.wait()


class HashingReader:
    def __init__(self, source):
        self.source = source
        self.digest = hashlib.sha256()

    def read(self, size):
        data = self.source.read(size)
        self.digest.update(data)
        return data


def archive_case(case):
    data = case / 'ducktape'
    archive = case / 'ducktape.tar.zst'
    manifest_path = case / 'ducktape.manifest.json'
    if not data.is_dir() or archive.exists() or manifest_path.exists():
        return 'skipped'
    files = []
    for base, dirs, names in os.walk(data, followlinks=False):
        dirs[:] = sorted(d for d in dirs if not (Path(base) / d).is_symlink())
        for name in sorted(names):
            path = Path(base) / name
            if not path.is_symlink() and path.is_file() and name != 'report.json':
                files.append(path)
    if not files:
        return 'skipped'
    if shutil.disk_usage(case).free < 100 * 1024 * 1024:
        raise RuntimeError('Less than 100 MiB free; stopped before archiving')
    temporary = case / '.ducktape.tar.zst.partial'
    if temporary.exists():
        raise RuntimeError(f'Partial archive already exists: {temporary}')
    entries = {}
    start = time.monotonic()
    with temporary.open('xb') as output:
        compressor = subprocess.Popen([ZSTD, '-q', '-3', '-c'], stdin=subprocess.PIPE, stdout=output)
        try:
            with tarfile.open(fileobj=compressor.stdin, mode='w|', format=tarfile.PAX_FORMAT) as tar:
                for path in files:
                    relative = path.relative_to(case).as_posix()
                    with path.open('rb') as source:
                        before = os.fstat(source.fileno())
                        info = tar.gettarinfo(str(path), arcname=relative)
                        reader = HashingReader(source)
                        tar.addfile(info, reader)
                        after = os.fstat(source.fileno())
                    if (before.st_size, before.st_mtime_ns, before.st_ino) != (after.st_size, after.st_mtime_ns, after.st_ino):
                        raise RuntimeError(f'File changed during archiving: {path}')
                    entries[relative] = {'sha256': reader.digest.hexdigest(), 'size': before.st_size,
                                         'mtime_ns': before.st_mtime_ns, 'inode': before.st_ino}
            compressor.stdin.close()
            if compressor.wait() != 0:
                raise RuntimeError('Compression failed')
        except BaseException:
            compressor.kill()
            compressor.wait()
            raise
        output.flush()
        os.fsync(output.fileno())

    decoder = subprocess.Popen([ZSTD, '-q', '-d', '-c', str(temporary)], stdout=subprocess.PIPE)
    seen = set()
    try:
        with tarfile.open(fileobj=decoder.stdout, mode='r|') as tar:
            for member in tar:
                if not member.isfile() or member.name not in entries or member.name in seen:
                    raise RuntimeError(f'Unexpected archive member: {member.name}')
                digest = hashlib.sha256()
                source = tar.extractfile(member)
                while chunk := source.read(1024 * 1024):
                    digest.update(chunk)
                expected = entries[member.name]
                if member.size != expected['size'] or digest.hexdigest() != expected['sha256']:
                    raise RuntimeError(f'Archive verification failed: {member.name}')
                seen.add(member.name)
        decoder.stdout.close()
        if decoder.wait() != 0 or seen != entries.keys():
            raise RuntimeError('Archive decompression failed or members are missing')
    except BaseException:
        decoder.kill()
        decoder.wait()
        raise

    for relative, expected in entries.items():
        stat = (case / relative).stat()
        if (stat.st_size, stat.st_mtime_ns, stat.st_ino) != (expected['size'], expected['mtime_ns'], expected['inode']):
            raise RuntimeError(f'Source changed after archiving: {relative}')
    os.replace(temporary, archive)
    manifest = {'format': 'tar.zst', 'compression': 'zstd-3', 'archive': archive.name,
                'source_bytes': sum(entry['size'] for entry in entries.values()),
                'archive_bytes': archive.stat().st_size, 'files': entries}
    with manifest_path.open('x') as out:
        json.dump(manifest, out, indent=2)
        out.write('\n')
        out.flush()
        os.fsync(out.fileno())
    for relative in entries:
        (case / relative).unlink()
    return f"archived {len(entries)} files {manifest['source_bytes']} -> {manifest['archive_bytes']} bytes in {time.monotonic() - start:.1f}s"

