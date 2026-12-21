[![CI](https://github.com/ACCESS-NRI/esmf-trace/actions/workflows/ci.yml/badge.svg)](https://github.com/ACCESS-NRI/esmf-trace/actions/workflows/ci.yml)
[![CD](https://github.com/ACCESS-NRI/esmf-trace/actions/workflows/CD.yml/badge.svg)](https://github.com/ACCESS-NRI/esmf-trace/actions/workflows/CD.yml)
[![Check links](https://github.com/ACCESS-NRI/esmf-trace/actions/workflows/check_links.yml/badge.svg)](https://github.com/ACCESS-NRI/esmf-trace/actions/workflows/check_links.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue?style=flat-square)](https://opensource.org/license/apache-2-0)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

# esmf-trace

## About
**esmf-trace** is a lightweight tool for extracting and visualising runtime profiling data from the
[ESMF NUOPC coupler](https://earthsystemmodeling.org/). 

The goal of **esmf-trace** is to make this profiling data easier to use by:
 - Extracting raw timing information from ESMF traces
 - Saving the results in a clean, user-friendly format
 - Providing optional interactive visualisations for quick exploration

This helps developers and researchers identify performance bottlenecks and optimise ACCESS model workflows.

## Background
Some ACCESS model configurations (such as *ACCESS-OM3*) rely on the ESMF NUOPC coupler to connect different model components (e.g. *MOM6*, *CICE6*, *WW3*).

ESMF includes a built-in profiling system that automatically collects timing statistics for all model phases. For ACCESS models under a Payu workflow, this can be enabled by setting the environment variable in `config.yaml`:

```bash
env:
  ESMF_RUNTIME_PROFILE: "on"
  ESMF_RUNTIME_TRACE: "on"
  ESMF_RUNTIME_PROFILE_OUTPUT: "BINARY"
```

timing data for every ESMF component invoked during a coupled model run is recorded.

## Installation

Use Python 3.11 or newer. To read CTF streams you also need the external
[Babeltrace 2](https://github.com/efficios/babeltrace) Python bindings (`bt2`).
You can summarise existing timeseries without them.

On Gadi, load the module **before** creating the environment so the Python
interpreter and bindings match. Use a compute node for large traces.

```bash
module use /g/data/vk83/modules
module load model-tools/babeltrace2/2.1.2-2
python3 -m venv .venv
source .venv/bin/activate
python -c "import bt2"
```

From a checkout, run `python -m pip install .`. Once a release is available,
install it with `python -m pip install esmf-trace` or
`conda install -c accessnri -c conda-forge esmf-trace` in a compatible
environment. Verify the installation with `esmf-trace --help`.

## Quick start

Start with one PET and one output. For an archive containing
`output000/traceout/metadata` and `esmf_stream_0000` (loose or in
`esmf_stream.tar` in that directory), save the following as `run.yaml`.
Replace the archive path, coupling interval in simulated seconds and
calendar with those of your run. The interval must divide 86400 exactly.
Use `gregorian` or `no_leap`.

```yaml
default_settings:
  post_base_path: ./post
  coupling_timestep_seconds: 3600
  simulation_calendar: no_leap
  max_workers: 1
  model_component: null
runs:
  - exact_path: /path/to/archive
    base_prefix: example
    output_index: "0"
    pets: "0"
```

Run `esmf-trace run-from-yaml --config run.yaml`. Open
`post/postprocessing_example/output000/example_flamegraph.html` in a
browser to inspect when regions ran and how they nest. The adjacent
`example_timeseries.json` contains durations in seconds. Here
`model_component: null` keeps all components within the depth limit.
A single PET cannot establish the load balance of a whole component.

To summarise these saved events, save the following as `summary.yaml`.

```yaml
default_settings:
  post_base_path: ./post
  all_runs_summary_path: ./post/summary.json
runs:
  - name: postprocessing_example
    output_index: "0"
```

Run `esmf-trace post-summary-from-yaml --config summary.yaml`. Inspect
`post/summary.json` or `post/summary_table.parquet`. For each component,
`hits` counts calls and `tavg` is their mean duration in seconds. The
`combine` row pools individual calls across the selected outputs and PETs.
When you replace input traces at the same path, rerun processing with
`--force` to refresh existing results.

## Gadi development

Run `./setup_gadi.sh` from the repository root to create an editable
installation with test and notebook tools. Run `source activate_gadi.sh`
in each new session. To add the optional ACCESS profiling workspace,
run `python -m pip install -r requirements-access.txt` separately.

## Releasing

1. Update `HISTORY.rst`, check the Zenodo credits and merge the reviewed
   changes into `main` after CI passes.
2. Verify the release commit and confirm that the repository has access
   to `PYPI_TOKEN`, `ANACONDA_TOKEN` and `ANACONDA_USERNAME`.
3. When authorised, create and push a signed numeric `MAJOR.MINOR.PATCH`
   tag on that commit, for example `0.1.0`. Pushing it starts publication.
4. CI checks the built and installed versions against the tag. The shared
   ACCESS-NRI workflow publishes to Conda and PyPI and creates a GitHub
   Release with the distributions and recipe.
5. Check both registries and the release assets. Test installation in a
   clean environment and confirm the version with
   `python -c "import access.esmf_trace as t; print(t.__version__)"`.
   If a step failed, check which packages were already published before
   retrying. Leave published tags in place.

## Acknowledgements

Thanks to Davide Marchegiani ([@atteggiani](https://github.com/atteggiani))
for setting up the documentation infrastructure and contributing to the
CI/CD workflows for testing and publishing esmf-trace.
