from pathlib import Path

import numpy as np
import pytest

from access.esmf_trace.config import (
    ConfigError,
    _norm_pets,
    load_post_summary_config,
    load_run_config,
    load_yaml_config,
    parse_post_summary_config,
    parse_run_config,
)
from access.esmf_trace.tmp_yaml_parser import write_yaml


def _base_post_summary_data(**default_overrides):
    default_settings = {"post_base_path": "/some/base"}
    default_settings.update(default_overrides)
    return {
        "default_settings": default_settings,
        "runs": [{"name": "case_a"}],
    }


def _base_run_defaults(**overrides):
    default_settings = {
        "coupling_timestep_seconds": 900,
        "simulation_calendar": "gregorian",
    }
    default_settings.update(overrides)
    return default_settings


class TestNormPets:
    def test_none(self):
        assert _norm_pets(None) is None

    def test_int(self):
        assert _norm_pets(3) == [3]

    def test_list_sorted_and_deduped(self):
        assert _norm_pets([3, 1, 1, 2]) == [1, 2, 3]

    def test_tuple_and_set(self):
        assert _norm_pets((2, 1)) == [1, 2]
        assert _norm_pets({4, 2}) == [2, 4]

    def test_string_delegates_to_extract_pets(self):
        assert _norm_pets("0,3-5") == [0, 3, 4, 5]

    def test_numpy_integers(self):
        # a PET taken from a DataFrame's pet column is a numpy integer
        assert _norm_pets(np.int64(3)) == [3]
        assert _norm_pets(np.array([3, 1, 1])) == [1, 3]


class TestParsePostSummaryConfigValidation:
    def test_missing_required_top_level_keys_raises(self):
        with pytest.raises(ConfigError, match="default_settings"):
            parse_post_summary_config({"runs": []})

    def test_missing_post_base_path_raises(self):
        with pytest.raises(ConfigError, match="post_base_path"):
            parse_post_summary_config({"default_settings": {}, "runs": []})

    def test_missing_run_name_raises(self):
        data = _base_post_summary_data()
        data["runs"] = [{}]
        with pytest.raises(ConfigError, match="name"):
            parse_post_summary_config(data)

    def test_both_include_flags_false_raises(self):
        data = _base_post_summary_data(include_combined=False, include_per_output=False)
        with pytest.raises(ConfigError, match="include_combined.*include_per_output"):
            parse_post_summary_config(data)

    def test_runs_must_be_a_list(self):
        data = _base_post_summary_data()
        data["runs"] = {"name": "case_a"}
        with pytest.raises(ConfigError, match="runs"):
            parse_post_summary_config(data)


class TestUnknownKeyRejection:
    """
    A mistyped key used to be silently dropped, leaving the setting at its
    default with no indication anything was wrong.
    """

    def test_typo_in_default_settings_raises(self):
        data = _base_post_summary_data()
        data["default_settings"]["inclde_combined"] = False  # typo
        with pytest.raises(ConfigError, match="inclde_combined"):
            parse_post_summary_config(data)

    def test_typo_in_default_overrides_raises(self):
        with pytest.raises(ConfigError, match="include_combine"):
            parse_post_summary_config(
                _base_post_summary_data(),
                default_overrides={"include_combine": False},  # missing trailing 'd'
            )

    def test_typo_in_run_entry_raises(self):
        data = _base_post_summary_data()
        data["runs"] = [{"name": "case_a", "stats_start_idx": 2}]
        with pytest.raises(ConfigError, match="stats_start_idx"):
            parse_post_summary_config(data)

    def test_error_message_lists_valid_keys(self):
        data = _base_post_summary_data()
        data["default_settings"]["bogus"] = 1
        with pytest.raises(ConfigError, match="valid keys:.*include_combined"):
            parse_post_summary_config(data)

    @pytest.mark.parametrize("key", ["stream_prefix", "max_depth"])
    def test_run_config_keys_are_rejected_not_silently_ignored(self, key):
        # these mean something in a run config but nothing here; accepting
        # them would imply they have an effect.
        data = _base_post_summary_data(**{key: "whatever"})
        with pytest.raises(ConfigError, match=key):
            parse_post_summary_config(data)

    def test_run_config_keys_are_rejected_in_overrides(self):
        with pytest.raises(ConfigError, match="stream_prefix"):
            parse_post_summary_config(
                _base_post_summary_data(),
                default_overrides={"stream_prefix": "esmf_stream"},
            )

    def test_valid_config_parses_silently(self, capsys):
        parse_post_summary_config(_base_post_summary_data(pets="0,1", include_combined=False))
        assert capsys.readouterr().out == ""

    def test_every_post_summary_field_is_accepted(self, tmp_path):
        # guards against the known-key set drifting from the dataclass
        data = _base_post_summary_data(
            model_component="a",
            pets="0,1",
            stats_start_index=1,
            stats_end_index=5,
            timeseries_suffix="_ts.json",
            all_runs_summary_path=str(tmp_path / "out.json"),
            include_combined=True,
            include_per_output=True,
        )
        data["runs"] = [
            {
                "name": "case_a",
                "output_index": "0-2",
                "model_component": "a",
                "pets": [0],
                "stats_start_index": 1,
                "stats_end_index": 5,
                "summary_path": str(tmp_path / "run.json"),
            }
        ]
        defaults, runs = parse_post_summary_config(data)
        assert defaults.timeseries_suffix == "_ts.json"
        assert runs[0].output_index == [0, 1, 2]


class TestParsePostSummaryConfigDefaults:
    def test_defaults_fall_back_to_true_when_unset(self):
        defaults, _ = parse_post_summary_config(_base_post_summary_data())
        assert defaults.include_combined is True
        assert defaults.include_per_output is True
        assert defaults.timeseries_suffix == "_timeseries.json"
        assert defaults.post_base_path == Path("/some/base")

    def test_explicit_include_flags_respected(self):
        defaults, _ = parse_post_summary_config(
            _base_post_summary_data(include_combined=False, include_per_output=True)
        )
        assert defaults.include_combined is False
        assert defaults.include_per_output is True

    def test_default_pets_and_model_component_normalised(self):
        data = _base_post_summary_data(pets="0,3-4", model_component="a, b")
        defaults, _ = parse_post_summary_config(data)
        assert defaults.pets == [0, 3, 4]
        assert defaults.model_component == ["a", "b"]


class TestParsePostSummaryConfigPerRunInheritance:
    def test_run_inherits_defaults_when_unset(self):
        data = _base_post_summary_data(pets="0,1", model_component="comp_a", stats_start_index=2)
        _, runs = parse_post_summary_config(data)
        (run,) = runs
        assert run.pets == [0, 1]
        assert run.model_component == ["comp_a"]
        assert run.stats_start_index == 2

    def test_run_level_value_overrides_default_when_no_global_override(self):
        data = _base_post_summary_data(pets="0,1")
        data["runs"] = [{"name": "case_a", "pets": [9, 9, 2]}]
        _, runs = parse_post_summary_config(data)
        (run,) = runs
        assert run.pets == [2, 9]

    def test_default_overrides_apply_to_every_run_even_when_run_sets_its_own_value(self):
        data = _base_post_summary_data(pets="0,1")
        data["runs"] = [
            {"name": "case_a", "pets": [9]},
            {"name": "case_b"},
        ]
        _, runs = parse_post_summary_config(data, default_overrides={"pets": [5]})
        assert [r.pets for r in runs] == [[5], [5]]

    def test_output_index_parsed_from_string(self):
        data = _base_post_summary_data()
        data["runs"] = [{"name": "case_a", "output_index": "0,2-3"}]
        _, runs = parse_post_summary_config(data)
        assert runs[0].output_index == [0, 2, 3]

    def test_output_index_parsed_from_list_of_mixed_types(self):
        data = _base_post_summary_data()
        data["runs"] = [{"name": "case_a", "output_index": ["1", 2]}]
        _, runs = parse_post_summary_config(data)
        assert runs[0].output_index == [1, 2]

    def test_output_index_absent_is_none(self):
        _, runs = parse_post_summary_config(_base_post_summary_data())
        assert runs[0].output_index is None

    def test_per_run_summary_path_does_not_inherit_default(self, tmp_path):
        save_path = tmp_path / "all_runs.json"
        data = _base_post_summary_data(all_runs_summary_path=str(save_path))
        data["runs"] = [{"name": "case_a"}]
        _, runs = parse_post_summary_config(data)
        assert runs[0].summary_path is None

    def test_per_run_summary_path_honoured_when_declared_on_the_run(self, tmp_path):
        run_save_path = tmp_path / "per_run.json"
        data = _base_post_summary_data()
        data["runs"] = [{"name": "case_a", "summary_path": str(run_save_path)}]
        _, runs = parse_post_summary_config(data)
        assert runs[0].summary_path == run_save_path


class TestLoadPostSummaryConfig:
    def test_accepts_a_plain_dict(self):
        defaults, runs = load_post_summary_config(_base_post_summary_data())
        assert defaults.post_base_path == Path("/some/base")
        assert len(runs) == 1

    def test_accepts_a_yaml_file_path(self, tmp_path):
        yaml_path = tmp_path / "post_summary.yaml"
        write_yaml(_base_post_summary_data(), yaml_path)
        defaults, runs = load_post_summary_config(yaml_path)
        assert defaults.post_base_path == Path("/some/base")
        assert runs[0].name == "case_a"


class TestLoadYamlConfigDispatch:
    def test_post_summary_kind_delegates(self, tmp_path):
        yaml_path = tmp_path / "post_summary.yaml"
        write_yaml(_base_post_summary_data(), yaml_path)
        defaults, runs = load_yaml_config(yaml_path, kind="post-summary")
        assert defaults.post_base_path == Path("/some/base")
        assert len(runs) == 1

    def test_run_kind_requires_exact_path_or_full_triplet(self, tmp_path):
        yaml_path = tmp_path / "run.yaml"
        write_yaml(
            {
                "default_settings": _base_run_defaults(),
                "runs": [{"run_base": "/x"}],
            },
            yaml_path,
        )
        with pytest.raises(ConfigError, match="exact_path"):
            load_yaml_config(yaml_path, kind="run")

    def test_run_kind_builds_settings_with_defaults(self, tmp_path):
        yaml_path = tmp_path / "run.yaml"
        write_yaml(
            {
                "default_settings": _base_run_defaults(
                    post_base_path="/base",
                    max_depth=3,
                ),
                "runs": [{"exact_path": "/some/exact/path"}],
            },
            yaml_path,
        )
        defaults, runs = load_yaml_config(yaml_path, kind="run")
        assert defaults.max_depth == 3
        assert defaults.merge_gap_ns == 1000
        assert defaults.coupling_timestep_seconds == 900
        assert defaults.simulation_calendar == "gregorian"
        assert runs[0].exact_path == Path("/some/exact/path")

    def test_invalid_kind_raises_value_error(self, tmp_path):
        yaml_path = tmp_path / "run.yaml"
        write_yaml({"default_settings": {}, "runs": []}, yaml_path)
        with pytest.raises(ValueError, match="Invalid config kind"):
            load_yaml_config(yaml_path, kind="bogus")


class TestParseRunConfig:
    """
    Run configs used to be validated only on the YAML path, and only for a
    missing exact_path - typos were dropped silently and a dict config
    (what ACCESSRunConfigBuilder produces) skipped the checks entirely.
    """

    def _data(self, default=None, runs=None):
        return {
            "default_settings": _base_run_defaults(
                post_base_path="/base",
                **(default or {}),
            ),
            "runs": (runs if runs is not None else [{"exact_path": "/x", "base_prefix": "p"}]),
        }

    def test_valid_config_parses(self):
        defaults, runs = parse_run_config(self._data({"max_depth": 3}))
        assert defaults.max_depth == 3
        assert runs[0].exact_path == Path("/x")

    def test_staging_dir_is_accepted(self):
        defaults, _ = parse_run_config(self._data({"staging_dir": "/scratch/stage"}))
        assert defaults.staging_dir == "/scratch/stage"
        assert parse_run_config(self._data())[0].staging_dir is None

    def test_typo_in_default_settings_is_rejected(self):
        with pytest.raises(ConfigError, match="max_dpeth"):
            parse_run_config(self._data({"max_dpeth": 99}))

    def test_typo_in_a_run_entry_is_rejected(self):
        with pytest.raises(ConfigError, match="base_prefx"):
            parse_run_config(self._data(runs=[{"exact_path": "/x", "base_prefx": "p"}]))

    def test_typo_in_overrides_is_rejected(self):
        with pytest.raises(ConfigError, match="run_overrides"):
            parse_run_config(self._data(), default_overrides={"max_dpeth": 9})

    def test_overrides_are_applied(self):
        defaults, _ = parse_run_config(self._data({"max_depth": 3}), default_overrides={"max_depth": 20})
        assert defaults.max_depth == 20

    def test_empty_config_raises_config_error(self):
        with pytest.raises(ConfigError, match="run config"):
            parse_run_config(None)

    def test_missing_runs_key_raises_config_error(self):
        with pytest.raises(ConfigError, match="runs"):
            parse_run_config({"default_settings": {"post_base_path": "/base"}})

    def test_non_numeric_max_depth_raises_config_error(self):
        with pytest.raises(ConfigError, match="default_settings"):
            parse_run_config(self._data({"max_depth": "deep"}))

    def test_run_without_any_input_path_is_rejected(self):
        with pytest.raises(ConfigError, match="exact_path"):
            parse_run_config(self._data(runs=[{"base_prefix": "p"}]))

    def test_partial_triplet_is_rejected(self):
        with pytest.raises(ConfigError, match="exact_path"):
            parse_run_config(self._data(runs=[{"run_base": "/b", "run_name": "n"}]))

    def test_full_triplet_is_accepted(self):
        _, runs = parse_run_config(self._data(runs=[{"run_base": "/b", "run_name": "n", "branch": "br"}]))
        assert runs[0].run_name == "n"

    def test_no_post_base_path_anywhere_is_rejected(self):
        with pytest.raises(ConfigError, match="post_base_path"):
            parse_run_config(
                {
                    "default_settings": _base_run_defaults(),
                    "runs": [{"exact_path": "/x"}],
                }
            )

    def test_a_run_may_supply_its_own_post_base_path(self):
        _, runs = parse_run_config(
            {
                "default_settings": _base_run_defaults(),
                "runs": [{"exact_path": "/x", "post_base_path": "/own"}],
            }
        )
        assert runs[0].post_base_path == "/own"

    def test_coupling_timestep_seconds_is_required(self):
        data = self._data()
        del data["default_settings"]["coupling_timestep_seconds"]

        with pytest.raises(ConfigError, match="coupling_timestep_seconds"):
            parse_run_config(data)

    def test_simulation_calendar_is_required(self):
        data = self._data()
        del data["default_settings"]["simulation_calendar"]

        with pytest.raises(ConfigError, match="simulation_calendar"):
            parse_run_config(data)

    @pytest.mark.parametrize(
        "value",
        [None, 0, -1, 1.5, "900", True],
    )
    def test_invalid_coupling_timestep_seconds_is_rejected(self, value):
        with pytest.raises(ConfigError, match="coupling_timestep_seconds"):
            parse_run_config(self._data({"coupling_timestep_seconds": value}))

    @pytest.mark.parametrize(
        "calendar",
        [
            "noleap",
            "standard",
            "NO_LEAP",
            "no-leap",
            "",
        ],
    )
    def test_invalid_simulation_calendar_is_rejected(
        self,
        calendar,
    ):
        with pytest.raises(ConfigError, match="simulation_calendar"):
            parse_run_config(self._data({"simulation_calendar": calendar}))

    @pytest.mark.parametrize(
        "calendar",
        ["gregorian", "no_leap"],
    )
    def test_supported_simulation_calendar_is_accepted(self, calendar):
        defaults, _ = parse_run_config(self._data({"simulation_calendar": calendar}))
        assert defaults.simulation_calendar == calendar

    def test_simulation_start_datetime_remains_optional(self):
        defaults, _ = parse_run_config(self._data())
        assert defaults.simulation_start_datetime is None


class TestLoadRunConfig:
    def test_accepts_a_yaml_path(self, tmp_path):
        path = tmp_path / "run.yaml"
        write_yaml(
            {
                "default_settings": _base_run_defaults(
                    post_base_path="/base",
                ),
                "runs": [{"exact_path": "/x"}],
            },
            path,
        )

        defaults, runs = load_run_config(path)

        assert defaults.post_base_path == "/base"
        assert defaults.coupling_timestep_seconds == 900
        assert defaults.simulation_calendar == "gregorian"
        assert len(runs) == 1

    def test_accepts_an_equivalent_dict(self):
        defaults, runs = load_run_config(
            {
                "default_settings": _base_run_defaults(
                    post_base_path="/base",
                ),
                "runs": [{"exact_path": "/x"}],
            }
        )

        assert defaults.post_base_path == "/base"
        assert defaults.coupling_timestep_seconds == 900
        assert defaults.simulation_calendar == "gregorian"
        assert len(runs) == 1

    def test_a_dict_config_is_validated_like_a_yaml_one(self):
        """The dict form is what ACCESSRunConfigBuilder emits; it used to skip every check."""
        with pytest.raises(ConfigError, match="max_dpeth"):
            load_run_config(
                {
                    "default_settings": _base_run_defaults(
                        post_base_path="/b",
                        max_dpeth=9,
                    ),
                    "runs": [{"exact_path": "/x"}],
                }
            )
