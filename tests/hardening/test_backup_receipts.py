from pathlib import Path
from types import SimpleNamespace
import os
import subprocess
from mnemos.tools.styx.runner import BackupReceipt, _write_receipt

ROOT = Path(__file__).resolve().parents[2]


def test_preserve_styx_receipt(tmp_path):
    work = tmp_path / 'work'
    state = tmp_path / 'state'
    cfg = SimpleNamespace(work_dir=work, receipt_dir=state)
    receipt = BackupReceipt(host_label='sample', started_at='now')
    path = _write_receipt(cfg, receipt)
    assert path == state / 'styx-last-run.json'
    assert path.exists()


def test_validate_required_backup_source(tmp_path):
    target = tmp_path / 'target'
    target.mkdir()
    host = target / 'sample'
    host.mkdir()
    manifest = host / 'last-backup.json'
    manifest.write_text('{"ok": true}')
    config = tmp_path / 'config'
    config.write_text(f'BACKUP_TARGET={target}\nBACKUP_HOSTNAME=sample\nBACKUP_DIRECTORIES={tmp_path / "absent"}\n')
    result = subprocess.run(['bash', str(ROOT / 'mnemos/tools/backup/mnemos-backup-daily.sh')],
                            env={**os.environ, 'MNEMOS_BACKUP_CONFIG': str(config)}, capture_output=True)
    assert result.returncode != 0
    assert manifest.read_text() == '{"ok": true}'


def test_validate_optional_backup_source(tmp_path):
    source = tmp_path / 'source'
    source.mkdir()
    (source / 'sample.txt').write_text('sample')
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    rsync = bin_dir / 'rsync'
    rsync.write_text('#!/bin/bash\nmkdir -p "${@: -1}"\ncp "${@: -2:1}/sample.txt" "${@: -1}/sample.txt"\n')
    rsync.chmod(0o755)
    config = tmp_path / 'config'
    target = tmp_path / 'target'
    config.write_text(f'BACKUP_TARGET={target}\nBACKUP_HOSTNAME=sample\nBACKUP_DIRECTORIES={source}\nOPTIONAL_BACKUP_DIRECTORIES={tmp_path / "absent"}\n')
    env = {**os.environ, 'PATH': str(bin_dir) + ':' + os.environ['PATH'], 'MNEMOS_BACKUP_CONFIG': str(config)}
    script = str(ROOT / 'mnemos/tools/backup/mnemos-backup-daily.sh')
    result = subprocess.run(['bash', script], env=env, capture_output=True)
    assert result.returncode == 0
    manifest = target / 'sample/last-backup.json'
    previous = manifest.read_text()
    config.write_text(config.read_text().replace(f'BACKUP_DIRECTORIES={source}\n', f'BACKUP_DIRECTORIES={source}:{tmp_path / "required"}\n'))
    result = subprocess.run(['bash', script], env=env, capture_output=True)
    assert result.returncode != 0
    assert manifest.read_text() == previous


def _fake_rsync(tmp_path):
    """A minimal rsync stand-in: copies one sample file into the destination."""
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    rsync = bin_dir / 'rsync'
    rsync.write_text('#!/bin/bash\nmkdir -p "${@: -1}"\ncp "${@: -2:1}/sample.txt" "${@: -1}/sample.txt"\n')
    rsync.chmod(0o755)
    return bin_dir


def _run_backup(tmp_path, config_text, bin_dir=None):
    config = tmp_path / 'config'
    config.write_text(config_text)
    env = {**os.environ, 'MNEMOS_BACKUP_CONFIG': str(config)}
    if bin_dir is not None:
        env['PATH'] = str(bin_dir) + ':' + os.environ['PATH']
    script = str(ROOT / 'mnemos/tools/backup/mnemos-backup-daily.sh')
    return subprocess.run(['bash', script], env=env, capture_output=True)


def test_spaced_required_config_does_not_downgrade_to_optional(tmp_path):
    """Whitespace around ':' separators must not turn a required source optional.

    ``BACKUP_DIRECTORIES="present : absent"`` names ``absent`` as REQUIRED.
    Matching against the raw string fails here (the raw text around the path
    still carries the spaces), which used to downgrade the missing directory
    to "optional", exit 0, and publish a manifest reporting a complete backup.
    The run must instead fail and leave any existing manifest untouched.
    """
    present = tmp_path / 'present'
    present.mkdir()
    (present / 'sample.txt').write_text('sample')
    absent = tmp_path / 'absent'
    target = tmp_path / 'target'
    host_dir = target / 'sample'
    host_dir.mkdir(parents=True)
    manifest = host_dir / 'last-backup.json'
    manifest.write_text('{"ok": true}')

    bin_dir = _fake_rsync(tmp_path)
    result = _run_backup(
        tmp_path,
        f'BACKUP_TARGET={target}\n'
        f'BACKUP_HOSTNAME=sample\n'
        f'BACKUP_DIRECTORIES="{present} : {absent}"\n',
        bin_dir,
    )
    assert result.returncode != 0, result.stdout + result.stderr
    assert b'required source is absent' in result.stdout + result.stderr
    assert manifest.read_text() == '{"ok": true}'


def test_spaced_required_config_with_all_sources_present_succeeds(tmp_path):
    """The trimmed comparison must not reject a config whose sources exist."""
    first = tmp_path / 'first'
    second = tmp_path / 'second'
    for directory in (first, second):
        directory.mkdir()
        (directory / 'sample.txt').write_text('sample')
    target = tmp_path / 'target'

    bin_dir = _fake_rsync(tmp_path)
    result = _run_backup(
        tmp_path,
        f'BACKUP_TARGET={target}\n'
        f'BACKUP_HOSTNAME=sample\n'
        f'BACKUP_DIRECTORIES=" {first} : {second} "\n',
        bin_dir,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert (target / 'sample/last-backup.json').exists()


def test_unspaced_required_config_still_fails_when_source_absent(tmp_path):
    """The unspaced form keeps its existing behaviour."""
    present = tmp_path / 'present'
    present.mkdir()
    (present / 'sample.txt').write_text('sample')
    absent = tmp_path / 'absent'
    target = tmp_path / 'target'

    bin_dir = _fake_rsync(tmp_path)
    result = _run_backup(
        tmp_path,
        f'BACKUP_TARGET={target}\n'
        f'BACKUP_HOSTNAME=sample\n'
        f'BACKUP_DIRECTORIES="{present}:{absent}"\n',
        bin_dir,
    )
    assert result.returncode != 0, result.stdout + result.stderr
    assert not (target / 'sample/last-backup.json').exists()


def test_required_source_keeps_backslashes_intact(tmp_path):
    """Trimming must not rewrite a backslash in a required source path.

    ``xargs`` applies its own quoting rules, so ``/data/night\\1`` was handed
    to the existence check as ``/data/night1`` -- a different, missing path --
    and the run failed on a source that is actually present.
    """
    source = tmp_path / ('night' + '\\1')
    source.mkdir()
    (source / 'sample.txt').write_text('sample')
    target = tmp_path / 'target'

    bin_dir = _fake_rsync(tmp_path)
    result = _run_backup(
        tmp_path,
        f'BACKUP_TARGET={target}\n'
        f'BACKUP_HOSTNAME=sample\n'
        f'BACKUP_DIRECTORIES="{source}"\n'
        f'OPTIONAL_BACKUP_DIRECTORIES={tmp_path / "absent-optional"}\n',
        bin_dir,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert (target / 'sample/last-backup.json').exists()
