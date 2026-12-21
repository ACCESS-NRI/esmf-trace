"""Exercise publication across independent processes without needing native CTF data."""

import argparse
import fcntl
import json
import multiprocessing
from pathlib import Path
from unittest.mock import patch

import pytest

from access.esmf_trace import batch_runs
from access.esmf_trace.common_vars import INCOMPLETE_MARKER
from access.esmf_trace.postprocess import _collect_case_jsons, _load_timeseries_json


def _publish(directory, writer):
    def write_outputs(ns):
        (ns.post_dir / "x_timeseries.json").write_text(json.dumps([{"writer": writer}]))
        (ns.post_dir / "x_flamegraph.html").write_text(writer)
        return 0, "ok"

    job = batch_runs._Job(argparse.Namespace(base_prefix="x"), "x", directory, {"writer": writer})
    with patch.object(batch_runs, "single_run", write_outputs):
        return batch_runs.run_one_job(job)


def _pause_first_writer(directory, paused, resume):
    replace = Path.replace

    def pause_after_json(path, target):
        result = replace(path, target)
        if path.name == "x_timeseries.json":
            paused.set()
            assert resume.wait(30)
        return result

    with patch.object(Path, "replace", pause_after_json):
        assert _publish(directory, "A") == (0, "ok")


def test_overlapping_publications(tmp_path, monkeypatch):
    output = tmp_path / "case" / "output000"
    output.mkdir(parents=True)
    ctx = multiprocessing.get_context("spawn")
    paused, resume = ctx.Event(), ctx.Event()
    first = ctx.Process(target=_pause_first_writer, args=(output, paused, resume))
    first.start()
    try:
        assert paused.wait(30)
        # Probe the kernel lock without depending on scheduler timing. Readers
        # must wait even if the incomplete marker is already visible.
        flock = fcntl.flock

        def nonblocking(fd, operation):
            flock(fd, operation | fcntl.LOCK_NB)

        monkeypatch.setattr(fcntl, "flock", nonblocking)
        with pytest.raises(BlockingIOError):
            batch_runs._skip_decision(output, "x", {"writer": "A"}, False)
        with pytest.raises(BlockingIOError):
            _collect_case_jsons(tmp_path, "case", None, "_timeseries.json")
        with pytest.raises(BlockingIOError):
            _load_timeseries_json(output / "x_timeseries.json")

        other = output.with_name("output001")
        other.mkdir()
        assert _publish(other, "C") == (0, "ok")

        # Let A finish only once B actually contends for the same lock.
        def release_first_writer(fd, operation):
            with pytest.raises(BlockingIOError):
                nonblocking(fd, operation)
            resume.set()
            flock(fd, operation)

        monkeypatch.setattr(fcntl, "flock", release_first_writer)
        assert _publish(output, "B") == (0, "ok")
        assert resume.is_set()
    finally:
        resume.set()
        first.join(30)
        if first.is_alive():
            first.terminate()
            first.join()

    assert first.exitcode == 0
    monkeypatch.setattr(fcntl, "flock", flock)
    assert not (output / INCOMPLETE_MARKER).exists()
    assert _load_timeseries_json(output / "x_timeseries.json").writer.tolist() == ["B"]
    assert (output / "x_flamegraph.html").read_text() == "B"
    assert batch_runs._skip_decision(output, "x", {"writer": "B"}, False)[0]
    assert not batch_runs._skip_decision(output, "x", {"writer": "A"}, False)[0]


def test_interruption_after_discovery(tmp_path):
    output = tmp_path / "case" / "output000"
    output.mkdir(parents=True)
    assert _publish(output, "A") == (0, "ok")
    (path,) = _collect_case_jsons(tmp_path, "case", None, "_timeseries.json")
    (output / INCOMPLETE_MARKER).touch()
    with pytest.raises(ValueError, match="incomplete"):
        _load_timeseries_json(path)
