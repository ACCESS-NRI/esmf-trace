import json
from pathlib import Path

import pandas as pd
import pytest

from access.esmf_trace import post_summary_from_config, run_from_config
from access.esmf_trace.config import ConfigError, parse_post_summary_config, parse_run_config


@pytest.mark.parametrize(("selector", "expected"), [(0, 1), (1, 9), ("0", 1), ([1], 9), ("0-1", 5), (None, 5)])
def test_summary_selects_only_requested_outputs(tmp_path, selector, expected):
    for idx, duration in enumerate([1, 9]):
        output = tmp_path / "case" / f"output{idx:03d}"
        output.mkdir(parents=True)
        row = {"pet": 0, "model_component": "OCN", "start": 0, "duration_s": duration}
        (output / "x_timeseries.json").write_text(json.dumps([row]))
    summary = post_summary_from_config(
        {
            "default_settings": {"post_base_path": str(tmp_path)},
            "runs": [{"name": "case", "output_index": selector, "pets": 0}],
        }
    )
    assert summary.loc["case/combine/OCN", "tavg"] == expected


@pytest.mark.parametrize("key", ["output_index", "pets"])
@pytest.mark.parametrize("value", [False, 1.5, [True], [0.5], {}, -1, "3-1", "0,3-1", "0,3--1", "3-1,0", []])
def test_invalid_selections_never_mean_all(key, value):
    defaults = {"post_base_path": "post"}
    with pytest.raises(ConfigError, match=key):
        parse_post_summary_config({"default_settings": defaults, "runs": [{"name": "x", key: value}]})
    defaults.update(coupling_timestep_seconds=900, simulation_calendar="gregorian")
    with pytest.raises(ConfigError, match=key):
        parse_run_config(
            {"default_settings": defaults, "runs": [{"exact_path": "archive", "base_prefix": "x", key: value}]}
        )


@pytest.mark.parametrize("selector", ["", "   "])
def test_blank_output_is_not_an_all_outputs_request(selector):
    defaults = {"post_base_path": "post"}
    with pytest.raises(ConfigError, match="output_index"):
        parse_post_summary_config({"default_settings": defaults, "runs": [{"name": "x", "output_index": selector}]})
    defaults.update(coupling_timestep_seconds=900, simulation_calendar="gregorian")
    with pytest.raises(ConfigError, match="output_index"):
        parse_run_config(
            {
                "default_settings": defaults,
                "runs": [{"exact_path": "archive", "base_prefix": "x", "output_index": selector}],
            }
        )


@pytest.mark.parametrize("selector", ["0,4-2:2", "0,1-3:", "0,1-3:0"])
def test_invalid_pet_range_cannot_disappear(selector):
    with pytest.raises(ConfigError, match="pets"):
        parse_post_summary_config(
            {"default_settings": {"post_base_path": "post", "pets": selector}, "runs": [{"name": "x"}]}
        )


@pytest.mark.parametrize("key", ["pets", "output_index"])
@pytest.mark.parametrize("value", ["&flag false", "[0, &flag true]"])
def test_yaml_anchored_bool_is_not_an_index(tmp_path, key, value):
    cfg = tmp_path / "summary.yaml"
    cfg.write_text(f"""default_settings:
  post_base_path: {tmp_path}
runs:
  - name: x
    {key}: {value}
""")
    with pytest.raises(ConfigError, match=key):
        post_summary_from_config(cfg)


def test_empty_legacy_timeseries_reports_source(tmp_path):
    output = tmp_path / "case" / "output000"
    output.mkdir(parents=True)
    (output / "x_timeseries.json").write_text("[]")
    with pytest.raises(ValueError, match="x_timeseries.json"):
        post_summary_from_config(
            {"default_settings": {"post_base_path": str(tmp_path), "pets": 0}, "runs": [{"name": "case"}]}
        )


def test_processing_keeps_previous_results_on_failure(tmp_path, monkeypatch):
    # Keep the actual filtering, JSON writer, plot and settings logic. Only the
    # native CTF read and the process pool are replaced for this test.
    from concurrent.futures import ThreadPoolExecutor

    from access.esmf_trace import batch_runs, run

    monkeypatch.setattr(batch_runs, "ProcessPoolExecutor", ThreadPoolExecutor)

    def spans(**kwargs):
        assert kwargs["pets"] == [0]
        return pd.DataFrame(
            {
                "pet": [0, 0],
                "model_component": ["OCN", "ICE"],
                "start": [0, 1],
                "end": [10, 6],
                "duration_s": [10, 5],
                "depth": [0, 1],
            }
        )

    monkeypatch.setattr(run, "df_for_selected_streams", spans)
    for i in range(2):
        trace = tmp_path / "archive" / f"output00{i}" / "traceout"
        trace.mkdir(parents=True)
        (trace / "esmf_stream_0000").touch()
    cfg = tmp_path / "run.yaml"
    cfg.write_text(f"""default_settings:
  post_base_path: {tmp_path}
  coupling_timestep_seconds: 900
  simulation_calendar: gregorian
  simulation_start_datetime: 2000-01-01T00:00:00
  max_workers: 1
  model_component: OCN
runs:
  - exact_path: {tmp_path}/archive
    base_prefix: x
    pets: 0
    output_index: 0
""")
    assert run_from_config(cfg).n_ok == 1
    case = tmp_path / "postprocessing_x"
    assert not (case / "output001").exists()
    out = case / "output000"
    before = {p: p.read_bytes() for p in out.iterdir()}
    assert len(before) == 3
    settings = json.loads((out / "x_run_settings.json").read_text())
    assert settings["simulation_start_datetime"] == "2000-01-01T00:00:00"

    for overrides, error in [
        ({"model_component": "ICE", "simulation_start_datetime": "invalid"}, "isoformat"),
        ({"model_component": "typo"}, "model_component"),
    ]:
        result = run_from_config(cfg, run_overrides=overrides)
        assert result.n_fail == 1 and error in result.failures[0].message
        assert {p: p.read_bytes() for p in out.iterdir()} == before
        assert run_from_config(cfg).n_ok == 0

    # Interrupt publication before the final replacement. Neither the reader nor the
    # next run may treat the mixture as a completed job.
    replace = Path.replace

    def fail_on_settings(self, target):
        if self.name.endswith("_run_settings.json"):
            raise OSError("disk full")
        return replace(self, target)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", fail_on_settings)
        assert run_from_config(cfg, run_overrides={"model_component": "ICE"}).n_fail == 1
    with pytest.raises(ValueError, match="incomplete"):
        post_summary_from_config(
            {"default_settings": {"post_base_path": str(tmp_path)}, "runs": [{"name": "postprocessing_x"}]}
        )
    assert run_from_config(cfg).n_ok == 1
    assert json.loads((out / "x_timeseries.json").read_text())[0]["model_component"] == "OCN"
    assert run_from_config(cfg).n_ok == 0


@pytest.mark.parametrize("selector", [1, [1], "1", "1-1"])
def test_run_selection_preserves_single_output(selector):
    from access.esmf_trace.utils import extract_index_list_from_str, extract_pets

    _, (run,) = parse_run_config(
        {
            "default_settings": {
                "post_base_path": "post",
                "coupling_timestep_seconds": 900,
                "simulation_calendar": "gregorian",
            },
            "runs": [{"exact_path": "archive", "base_prefix": "x", "output_index": selector, "pets": selector}],
        }
    )
    assert extract_index_list_from_str(run.output_index) == [1]
    assert extract_pets(run.pets) == [1]


@pytest.mark.parametrize("prefix", [None, "", "/absolute", "nested/case", "../case"])
def test_reject_prefix_outside_staging_directory(tmp_path, prefix):
    with pytest.raises(ConfigError, match="base_prefix"):
        run_from_config(
            {
                "default_settings": {
                    "post_base_path": str(tmp_path),
                    "coupling_timestep_seconds": 900,
                    "simulation_calendar": "gregorian",
                },
                "runs": [{"exact_path": str(tmp_path), "base_prefix": prefix}],
            }
        )


def test_duplicate_destinations_fail_before_work_starts(tmp_path):
    (tmp_path / "output000" / "traceout").mkdir(parents=True)
    (tmp_path / "output000" / "traceout" / "esmf_stream_0000").touch()
    with pytest.raises(ConfigError, match="Multiple runs"):
        run_from_config(
            {
                "default_settings": {
                    "post_base_path": str(tmp_path),
                    "coupling_timestep_seconds": 900,
                    "simulation_calendar": "gregorian",
                },
                "runs": [{"exact_path": str(tmp_path), "base_prefix": "case"}] * 2,
            }
        )
