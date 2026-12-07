# FMI daily 1 km weather grids on GitHub Pages

A map of all of FMI's daily gridded variables, 1961 to yesterday. The browser reads the 1 km data
straight from FMI's NetCDF files on S3 through one *virtual* Icechunk store per variable. Only small
overviews and a time-series copy are kept on GitHub Pages: about 700 MB for all ten variables at the
default 16 km level.

| Variable | What | Years | Store on Pages | Overview packing |
|---|---|---|---|---|
| `Tday` | Daily mean temperature, °C | 1961– | ~77 MB | 0.1 °C |
| `Tmin` | Daily minimum temperature, °C | 1961– | ~77 MB | 0.1 °C |
| `Tmax` | Daily maximum temperature, °C | 1961– | ~77 MB | 0.1 °C |
| `Tgmin` | Ground (~5 cm) minimum temperature, °C | 1961–2022; 2021–22 only 1 May–15 Oct | ~72 MB | 0.1 °C |
| `RRday` | Precipitation, 24 h to 06 UTC, mm | 1961– | ~71 MB | 0.01 mm |
| `Snow` | Snow depth at 06 UTC, cm | 1961– | ~49 MB | 0.1 cm |
| `Rh` | Daily mean relative humidity, % | 1961– | ~95 MB | 0.1 % |
| `Psea` | Daily mean sea-level pressure, hPa | 1961– | ~59 MB | 0.1 hPa |
| `Globrad` | Daily global radiation, kJ/m² (shown in MJ/m²) | 1961– | ~102 MB | 10 kJ/m² |
| `ET0_FAO` | Reference evapotranspiration, mm | 1981–2023, April–September | ~30 MB | 0.01 mm |

Sizes are extrapolated from two-year test builds and the full Tday store (77 MB once old snapshots are
collected). The page's selector and the `#var=Snow&date=2025-02-15` link choose the variable and day.

| Path | What it is |
|---|---|
| `update_store.py` | Creates or incrementally updates one variable's store (`--var`, `--help` for options) |
| `web/index.html` | The map page (MapLibre + @carbonplan/zarr-layer + icechunk-js) |
| `web/serve.py` | Local static server with HTTP Range support, for testing |
| `.github/workflows/update-store.yml` | Scheduled update of all variables in parallel + Pages deploy |

## Store layout

One store per variable, `site/fmi_<var>.icechunk` (lower case), each laid out like this:

| Group | Content | Stored where |
|---|---|---|
| `0/` | 1 km, references to byte ranges in FMI's files, one per day | FMI's S3 bucket (nothing copied) |
| `1/` | 16 km overview (`--factors`, default 16), int16 (packing per variable, above), 32 days per shard | Pages |
| `2/`… | further overviews, only if more factors are given | Pages |
| `ts/` | the first overview again, chunked 4096 days × 8 × 8 for point time series | Pages |

### Choosing overview levels

`--factors` sets the overview levels as multiples of the 1 km grid. Each factor must divide the next.
They are fixed once the store exists, so use a new `--repo` path to change them. Measured sizes for
1961–2026 of Tday (map copy + time-series copy, which always uses the first factor). With all ten
variables on one site only `16` and `16 64` fit in 1 GB:

| `--factors` | Size | Notes |
|---|---|---|
| `16` (default) | ~77 MB | Zoomed-out views use 16 km, closer views load the 1 km day from FMI (3 MB) |
| `16 64` | ~82 MB | Adds a 64 km level for very zoomed-out views |
| `8` | ~250 MB | Sharper overview and series |
| `4 16` | ~460 MB | The original layout; one variable per Pages site |
| `32` | ~30 MB | 32 km cells (about 1,000 km²) smooth away coastal and lake effects in series |

Root attributes carry the zarr-conventions `multiscales`, `proj` and `spatial` metadata (written with
topozarr), so zarr-layer needs no configuration, plus `fmi:sources` (the ETag and first and last day of
each source file) and `fmi:last_day`, where the page opens.

The time axis is daily from 1 January of the first year in every store. Days a file does not cover
(ET0_FAO's October–March, Tgmin's winters in 2021–22) have no reference and read as missing, so the
same index means the same date as in a store of the same start year. Each year runs to 31 December
except the newest, which ends at its last day. Tday, Tmin, Tmax, RRday, Snow, Rh, Psea and Globrad are
HDF5 files with one contiguous block per year, split into per-day byte ranges. ET0_FAO and Tgmin are
NetCDF3 files whose records already are one day each.

## How updates work

Every run lists the bucket and compares ETags with `fmi:sources`. For each new or changed year it
recomputes that year's references (byte offsets differ between file versions), rewrites them in place,
recomputes the year's overviews from the 1 km data, and commits. After the last year it brings the
time-series copy up to date in one more commit. Its chunks span 4096 days, so rewriting them once per
year left dozens of stale copies (the first Tday build was 300 MB until garbage collection). FMI rewrites
the current-year file every night (about 22:30 UTC) and occasionally reprocesses the whole archive; both
are handled the same way. Every run expires snapshots older than 1 day (the `keep_days` input) and deletes the data only they used, including stores with no new data.

References are written with the source file's Last-Modified time, and the page opens the store with
`validateChecksums`. If FMI rewrites a file after the last update, its days show blank until the next run
instead of showing wrong data.

Because Pages has no storage of its own, the workflow runs one job per variable in parallel. Each job
mirrors its published store (listed in `fmi_<var>.icechunk.files.json`), updates it and passes it on as
an artifact. A final job puts the site together and deploys it if anything changed (manual runs always
deploy). A variable whose job failed, or that was left out with the `variables` input, keeps its
published store. The deploy is refused if the site would exceed 1000 MB.

## Setup

1. Push this repository to GitHub.
2. Settings → Pages → Source: **GitHub Actions**.
3. Actions → *Update FMI stores and deploy Pages* → **Run workflow**. The first run builds every
   variable from its first year, in parallel jobs (about 72 GB read from FMI's bucket per variable;
   Tday took 19 minutes on a GitHub runner). If a job gets close to the time limit, run it with
   `max_years` (for example 30) a few times: each run continues where the last one stopped.

After that the schedule runs every 3 hours; runs with nothing new exit in under a minute.

## Run locally

```bash
pip install -r requirements.txt
python update_store.py --var Tday --start-year 2020      # a few years, quick; writes site/fmi_tday.icechunk
python update_store.py --var ET0_FAO --start-year 2020   # one store per variable
cp web/index.html web/serve.py site/ && python site/serve.py 8000        # http://localhost:8000/
```

`python -m http.server` won't work: the sharded overviews are read with HTTP Range requests.

## Limits to know

- GitHub Pages sites can be at most 1 GB. All ten variables at the default 16 km level take about
  700 MB, plus up to a day of old snapshots. Finer overviews (`--factors 8`) don't fit for all of them.
- GitHub disables scheduled workflows in public repositories after 60 days without repository
  activity. Deploys don't count, so re-enable it in the Actions tab if that happens, or commit now and then.
- A new variable in the bucket needs an entry in `VARIABLES` (int16 packing) in `update_store.py`, in
  the workflow's matrix and `VARIABLES`, and in `VARS` in `web/index.html` (label, unit, colour range).
- ET0_FAO (last file 2023) and Tgmin (last file 2022) look discontinued; their stores stay as they are
  unless FMI adds or rewrites files.
