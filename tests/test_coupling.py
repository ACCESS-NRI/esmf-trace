import json

import pandas as pd
import pytest

from access.esmf_trace.coupling import (
    coupling_steps,
    coupling_steps_for_case,
    coupling_summary,
)

RUN = "[ESMF]/[ensemble] RunPhase1/[ESM0001] RunPhase1"
NS = 1_000_000_000

ICE_S = 2.0
SERIAL_S = 0.5
TRANSFER_S = 0.1

OCN_WORK = [3.0, 1.0, 3.0, 1.0, 3.0]


def _event(path, pet, start_s, end_s, depth=3):
    return {
        "model_component": path,
        "pet": pet,
        "start": round(start_s * NS),
        "end": round(end_s * NS),
        "duration_s": end_s - start_s,
        "depth": depth,
    }


def _timeseries(work, speed=None, n_med=1, med_speed=None, ice=None):
    """
    Simulate MED PETs 0..n_med-1 and, after them, the PETs of each concurrent
    component in `work` ({tag: per-step work}); speed[tag] gives one work
    multiplier per PET of that component (default one PET at 1.0).

    Per step the MED side sends to every component in turn, runs ICE for
    ICE_S (or ice[step]), collects every component in turn, then spends
    SERIAL_S. Each component waits in MED-TO-X until its data is sent.
    med_speed gives one multiplier per MED PET for its ICE and serial work
    (default 1.0 each). The connectors are collective, so a faster MED PET
    reaches the next one early and waits there.
    """
    speed = speed or {}
    med_speed = med_speed or (1.0,) * n_med
    rows = [_event("[ESMF]/[ensemble] Init 1/[ESM0001] IPDv02p5/[OCN-TO-MED] RunPhase1", 0, -5.0, -4.0)]
    pets, next_pet = {}, n_med
    for comp in work:
        pets[comp] = list(range(next_pet, next_pet + len(speed.get(comp, (1.0,)))))
        next_pet += len(pets[comp])
    comp_t = {pet: 0.0 for comp in work for pet in pets[comp]}
    ready = dict.fromkeys(range(n_med), 0.0)  # when each MED PET reaches the next MED-TO-X

    for i in range(len(next(iter(work.values())))):
        t, sent, finish = max(ready.values()), {}, {}
        for k, comp in enumerate(work):
            for pet in range(n_med):
                rows.append(
                    _event(f"{RUN}/[MED-TO-{comp}] RunPhase1", pet, ready[pet] if k == 0 else t, t + TRANSFER_S)
                )
            t += TRANSFER_S
            sent[comp] = t
        for comp, comp_work in work.items():
            for pet, multiplier in zip(pets[comp], speed.get(comp, (1.0,)), strict=True):
                start = max(comp_t[pet], sent[comp])
                rows.append(_event(f"{RUN}/[MED-TO-{comp}] RunPhase1", pet, comp_t[pet], start))
                comp_t[pet] = start + comp_work[i] * multiplier
                rows.append(_event(f"{RUN}/[{comp}] RunPhase1", pet, start, comp_t[pet]))
                rows.append(_event(f"{RUN}/[{comp}-TO-MED] RunPhase1", pet, comp_t[pet], comp_t[pet]))
            finish[comp] = max(comp_t[pet] for pet in pets[comp])
        ice_s = ICE_S if ice is None else ice[i]
        done = {pet: t + ice_s * med_speed[pet] for pet in range(n_med)}
        for pet in range(n_med):
            rows.append(_event(f"{RUN}/[ICE] RunPhase1", pet, t, done[pet]))
            rows.append(_event(f"{RUN}/[ICE] RunPhase1/cice_run_total", pet, t, done[pet], depth=4))
        t = max(done.values())
        for k, comp in enumerate(work):
            end = max(t, finish[comp])
            for pet in range(n_med):
                rows.append(_event(f"{RUN}/[{comp}-TO-MED] RunPhase1", pet, done[pet] if k == 0 else t, end))
            t = end
        for pet in range(n_med):
            ready[pet] = t + SERIAL_S * med_speed[pet]
            rows.append(_event(f"{RUN}/[MED] med_phases_restart_write", pet, t, ready[pet]))
    return pd.DataFrame(rows)


def test_steps_attribute_waits_to_the_slower_side():
    steps = coupling_steps(_timeseries({"OCN": OCN_WORK}))

    assert len(steps) == 4
    assert set(steps["component"]) == {"OCN"}
    assert steps["med_concurrent_s"].tolist() == pytest.approx([ICE_S] * 4)
    assert steps["med_serial_s"].tolist() == pytest.approx([SERIAL_S] * 4)
    assert steps["med_wait_s"].tolist() == pytest.approx([1.0, 0.0, 1.0, 0.0])
    # the ocean always waits through the serial phase and the transfer, and on
    # 1 s steps also for the last 1 s of ICE
    assert steps["wait_s"].tolist() == pytest.approx([0.6, 1.6, 0.6, 1.6])
    assert (steps["walltime_s"] - steps["active_s"] - steps["wait_s"]).abs().max() < 1e-12
    # ICE shares the MED PET, so it is MED-side work; the Init-phase connector is ignored
    assert steps["ice_active_s"].tolist() == pytest.approx([ICE_S] * 4)
    assert steps["med_active_s"].tolist() == pytest.approx([SERIAL_S] * 4)


def test_every_concurrent_component_is_analysed():
    steps = coupling_steps(_timeseries({"OCN": OCN_WORK, "WAV": [0.5] * 5}))
    ocn = steps[steps["component"] == "OCN"]
    wav = steps[steps["component"] == "WAV"]

    assert len(ocn) == len(wav) == 4
    # OCN's window spans the MED-TO-WAV send and ICE
    assert ocn["med_concurrent_s"].tolist() == pytest.approx([TRANSFER_S + ICE_S] * 4)
    assert ocn["med_wait_s"].tolist() == pytest.approx([0.9, 0.0, 0.9, 0.0])
    # WAV is never the bottleneck; its MED-side window holds ICE and, since OCN is
    # collected first, the MED side's 0.9 s wait on the 3 s ocean steps
    assert (wav["active_s"] < wav["med_concurrent_s"]).all()
    assert wav["med_wait_s"].tolist() == pytest.approx([0.0] * 4)
    assert wav["med_concurrent_s"].tolist() == pytest.approx([ICE_S + 0.9, ICE_S, ICE_S + 0.9, ICE_S])
    assert wav["med_serial_s"].tolist() == pytest.approx([SERIAL_S + TRANSFER_S] * 4)

    only_wav = coupling_steps(_timeseries({"OCN": OCN_WORK, "WAV": [0.5] * 5}), components="WAV")
    assert set(only_wav["component"]) == {"WAV"}

    with pytest.raises(ValueError, match=r"\[ICE\] has no run-phase PETs apart from MED"):
        coupling_steps(_timeseries({"OCN": OCN_WORK}), components="ICE")


def test_slice_and_explicit_pets():
    steps = coupling_steps(_timeseries({"OCN": OCN_WORK}), pets={"OCN": 1, "MED": "0"}, start_index=1, end_index=-1)
    assert steps["coupling_step"].tolist() == [1, 2]

    with pytest.raises(ValueError, match="not MED PETs"):
        coupling_steps(_timeseries({"OCN": [1.0, 1.0]}), pets={"MED": 1})


def test_blank_pet_range_selects_every_pet():
    # extract_pets reads a blank range as "all PETs", as RunSettings.pets does
    df = _timeseries({"OCN": OCN_WORK}, speed={"OCN": (1.0, 0.8)}, n_med=2)
    expected = coupling_steps(df)
    for blank in ("", "   "):
        pd.testing.assert_frame_equal(coupling_steps(df, pets={"MED": blank, "OCN": blank}), expected)


def test_several_pets_report_the_slowest():
    single = coupling_steps(_timeseries({"OCN": OCN_WORK}))
    several = coupling_steps(_timeseries({"OCN": OCN_WORK}, speed={"OCN": (1.0, 0.8)}, n_med=2))

    shared = ["walltime_s", "active_s", "wait_s", "med_concurrent_s", "med_wait_s", "med_serial_s"]
    pd.testing.assert_frame_equal(several[shared], single[shared])

    slow_only = coupling_steps(
        _timeseries({"OCN": OCN_WORK}, speed={"OCN": (1.0, 0.8)}, n_med=2), pets={"OCN": "2-3:2", "MED": [1]}
    )
    pd.testing.assert_frame_equal(slow_only[shared], single[shared])


def test_several_med_pets_report_the_slowest():
    # MED PET 1 does its ICE and serial work at full length, PET 0 at half: every MED-side column is PET 1's
    single = coupling_steps(_timeseries({"OCN": OCN_WORK}))
    several = coupling_steps(_timeseries({"OCN": OCN_WORK}, n_med=2, med_speed=(0.5, 1.0)))
    pd.testing.assert_frame_equal(several, single)

    fast_only = coupling_steps(_timeseries({"OCN": OCN_WORK}, n_med=2, med_speed=(0.5, 1.0)), pets={"MED": 0})
    assert (fast_only["med_wait_s"] > single["med_wait_s"]).all()
    assert (fast_only["ice_active_s"] < single["ice_active_s"]).all()


def test_clocks_of_different_pets_are_never_compared():
    # offsetting whole PETs' clocks, as on different nodes, changes nothing
    df = _timeseries({"OCN": OCN_WORK}, n_med=2, med_speed=(0.5, 1.0))
    shifted = df.copy()
    for pet, offset_s in ((1, 1000.0), (2, -777.0)):
        on_pet = shifted["pet"] == pet
        shifted.loc[on_pet, ["start", "end"]] += round(offset_s * NS)

    pd.testing.assert_frame_equal(coupling_steps(shifted), coupling_steps(df))


def test_med_pet_work_is_assigned_to_its_own_step():
    # ICE starts the moment MED-TO-OCN ends, at the very start of its step's window
    ice = [2.0, 1.0, 3.0, 1.5, 2.5]
    steps = coupling_steps(_timeseries({"OCN": OCN_WORK}, ice=ice))
    assert steps["ice_active_s"].tolist() == pytest.approx(ice[:4])


def test_walltime_adds_up_to_the_elapsed_time():
    # OCN PET 2 starts step 2 half a second late, so its step 1 is 0.5 s longer and its step 2 0.5 s shorter.
    # The mean over the PETs keeps the total at the elapsed time; the largest per step would add 0.5 s.
    df = _timeseries({"OCN": OCN_WORK}, speed={"OCN": (1.0, 1.0)})
    calls = df.index[(df["pet"] == 2) & df["model_component"].str.endswith("/[OCN] RunPhase1")]
    df.loc[calls[2], "start"] += NS // 2

    walltime = coupling_steps(df)["walltime_s"]
    single = coupling_steps(_timeseries({"OCN": OCN_WORK}))["walltime_s"]
    starts = df.loc[calls, "start"]
    assert walltime.sum() == pytest.approx((starts.iloc[-1] - starts.iloc[0]) / NS)
    assert walltime.tolist() == pytest.approx([single[0], single[1] + 0.25, single[2] - 0.25, single[3]])


def test_unequal_event_counts_raise():
    df = _timeseries({"OCN": [1.0, 1.0, 1.0]})
    df = df.drop(df[(df["pet"] == 1) & df["model_component"].str.endswith("[OCN] RunPhase1")].index[-1])
    with pytest.raises(ValueError, match="Unequal coupling event counts"):
        coupling_steps(df)


def test_summary():
    steps = coupling_steps(_timeseries({"OCN": OCN_WORK, "WAV": [0.5] * 5}))
    summary = coupling_summary(steps, coupling_timestep_seconds={"OCN": 3600, "WAV": 1800}, ncpus=10)

    assert summary.index.tolist() == ["OCN", "WAV"]
    ocn = summary.loc["OCN"]
    assert ocn["seconds_per_sim_day"] == pytest.approx(steps.loc[steps["component"] == "OCN", "walltime_s"].mean() * 24)
    assert ocn["core_hours_per_sim_year"] == pytest.approx(10 * ocn["seconds_per_sim_day"] * 365 / 3600)
    assert summary.loc["WAV", "seconds_per_sim_day"] == pytest.approx(2 * ocn["seconds_per_sim_day"])

    # 3 s ocean steps outrun the 2.1 s window by 0.9 s; the window outruns the 1 s steps by 1.1 s
    assert ocn["idle_on_component_s"] == pytest.approx(1.8 / 4)
    assert ocn["idle_on_med_s"] == pytest.approx(2.2 / 4)
    assert ocn["idle_on_component_steps"] == ocn["idle_on_med_steps"] == 2
    # WAV is never longer than its MED-side window
    assert summary.loc["WAV", "idle_on_med_steps"] == 4
    assert summary.loc["WAV", "idle_on_component_steps"] == 0


def test_summary_means_every_timing_column():
    steps = coupling_steps(_timeseries({"OCN": OCN_WORK}))
    summary = coupling_summary(steps)

    timing = ["walltime_s", "active_s", "wait_s", "med_concurrent_s", "med_wait_s", "med_serial_s", "ice_active_s"]
    for column in timing:
        assert summary.loc["OCN", f"{column[:-2]}_mean_s"] == pytest.approx(steps[column].mean())
    assert summary.loc["OCN", "ice_active_mean_s"] == pytest.approx(ICE_S)


def _with_rof(df, duration_s=0.2):
    """df plus a [ROF] run on the MED PET alongside every [ICE] run."""
    ice = df[df["model_component"] == f"{RUN}/[ICE] RunPhase1"]
    rof = ice.assign(
        model_component=f"{RUN}/[ROF] RunPhase1", end=ice["start"] + round(duration_s * NS), duration_s=duration_s
    )
    return pd.concat([df, rof], ignore_index=True)


def test_med_pet_component_outside_every_step_gets_zeros():
    # a [ROF] run before the first complete step still gives rof_active_s, as zeros, not a missing column
    df = _timeseries({"OCN": OCN_WORK, "WAV": [0.5] * 5})
    df = pd.concat([df, pd.DataFrame([_event(f"{RUN}/[ROF] RunPhase1", 0, -2.0, -1.9)])], ignore_index=True)

    steps = coupling_steps(df)
    assert steps["rof_active_s"].tolist() == [0.0] * len(steps)


def test_med_pet_component_in_one_output_only(tmp_path):
    # 0.2 s of ROF per step in output000 and none in output001: 0.1 s per step on average, not 0.2 s
    for index, df in ((0, _with_rof(_timeseries({"OCN": OCN_WORK}))), (1, _timeseries({"OCN": OCN_WORK}))):
        out = tmp_path / "postprocessing_case" / f"output{index:03d}"
        out.mkdir(parents=True)
        (out / "case_timeseries.json").write_text(json.dumps(df.to_dict("records")))

    steps = coupling_steps_for_case(tmp_path, "postprocessing_case")
    assert not steps["rof_active_s"].isna().any()
    assert coupling_summary(steps).loc["OCN", "rof_active_mean_s"] == pytest.approx(0.1)


def test_component_sharing_some_med_pets_is_refused():
    # OCN on the MED PET 0 as well as PET 1: part of its work runs in sequence with MED, so it is not concurrent
    df = _timeseries({"OCN": OCN_WORK})
    ocn = df[(df["pet"] == 1) & (df["model_component"] == f"{RUN}/[OCN] RunPhase1")]
    df = pd.concat([df, ocn.assign(pet=0)], ignore_index=True)

    with pytest.raises(ValueError, match=r"\[OCN\] cannot be analysed: it runs on MED PETs \[0\]"):
        coupling_steps(df, components="OCN")
    with pytest.raises(ValueError, match="No component runs on PETs apart from MED; left out"):
        coupling_steps(df)


def test_concurrent_components_sharing_pets_are_refused():
    # OCN and WAV on the same PET run in sequence with each other, so neither one's idle time is its own
    df = _timeseries({"OCN": OCN_WORK, "WAV": [0.5] * 5})
    df["pet"] = df["pet"].replace({2: 1})

    with pytest.raises(ValueError, match=r"\[OCN\] cannot be analysed: it shares PETs with \['WAV'\]"):
        coupling_steps(df, components="OCN")


def test_component_without_connectors_is_left_out():
    # a data component on its own PET with no [MED-TO-ROF] is not coupled step by step, so None skips it
    df = _timeseries({"OCN": OCN_WORK})
    rof = pd.DataFrame([_event(f"{RUN}/[ROF] RunPhase1", 5, float(i), i + 0.1) for i in range(5)])
    df = pd.concat([df, rof], ignore_index=True)

    assert coupling_steps(df)["component"].unique().tolist() == ["OCN"]
    with pytest.raises(ValueError, match=r"\[ROF\] cannot be analysed: it has no \[MED-TO-ROF\]"):
        coupling_steps(df, components="ROF")


def test_receiving_before_sending_is_refused():
    # swap the two connectors on the MED PET: X's data would come back before it was sent
    df = _timeseries({"OCN": OCN_WORK})
    on_med = df["pet"] == 0
    to_ocn, from_ocn = f"{RUN}/[MED-TO-OCN] RunPhase1", f"{RUN}/[OCN-TO-MED] RunPhase1"
    swap = {to_ocn: from_ocn, from_ocn: to_ocn}
    df.loc[on_med, "model_component"] = df.loc[on_med, "model_component"].replace(swap)

    with pytest.raises(ValueError, match="does not follow"):
        coupling_steps(df)


def test_summary_of_no_steps():
    # two coupling calls make one step, which end_index=-1 drops
    steps = coupling_steps(_timeseries({"OCN": [1.0, 1.0]}), end_index=-1)
    assert steps.empty

    summary = coupling_summary(steps, coupling_timestep_seconds=3600, ncpus=10)
    assert summary.empty
    assert summary.index.name == "component"
    assert {"n_steps", "walltime_mean_s", "wait_mean_s", "idle_on_med_s", "core_hours_per_sim_year"} <= set(
        summary.columns
    )


def test_steps_for_case(tmp_path):
    for index in (0, 1):
        out = tmp_path / "postprocessing_case" / f"output{index:03d}"
        out.mkdir(parents=True)
        rows = _timeseries({"OCN": [1.0, 3.0, 1.0]}).to_dict("records")
        (out / "case_timeseries.json").write_text(json.dumps(rows))

    steps = coupling_steps_for_case(tmp_path, "postprocessing_case")
    assert steps["output_name"].tolist() == ["output000"] * 2 + ["output001"] * 2
    assert set(steps["case_name"]) == {"postprocessing_case"}

    with pytest.raises(FileNotFoundError):
        coupling_steps_for_case(tmp_path, "missing")


def test_steps_for_case_keeps_output_order(tmp_path):
    # payu goes on from output999 to output1000, which sorts before output999 as text
    for index in (999, 1000):
        out = tmp_path / "postprocessing_case" / f"output{index:03d}"
        out.mkdir(parents=True)
        rows = _timeseries({"OCN": [1.0, 3.0, 1.0]}).to_dict("records")
        (out / "case_timeseries.json").write_text(json.dumps(rows))

    steps = coupling_steps_for_case(tmp_path, "postprocessing_case")
    assert steps["output_name"].unique().tolist() == ["output999", "output1000"]
