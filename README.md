# FMI daily 1 km temperature on GitHub Pages

A map of FMI's daily gridded temperature (1961 to yesterday). The 1 km data is read by the browser
straight from FMI's NetCDF files on S3 through a *virtual* Icechunk store; only small overviews and a
time-series copy are stored on GitHub Pages (about 85 MB for the full record with the default 16 km level).

| Path | What it is |
|---|---|
| `update_store.py` | Creates or incrementally updates the Icechunk store (`--help` for options) |
| `web/index.html` | The map page (MapLibre + @carbonplan/zarr-layer + icechunk-js) |
| `web/serve.py` | Local static server with HTTP Range support, for testing |
| `.github/workflows/update-store.yml` | Scheduled update + Pages deploy |

## Store layout

| Group | Content | Stored where |
|---|---|---|
| `0/` | 1 km, references to byte ranges in FMI's files, one per day | FMI's S3 bucket (nothing copied) |
| `1/` | 16 km overview (`--factors`, default 16), int16 at 0.1 °C, 32 days per shard | Pages |
| `2/`… | further overviews, only if more factors are given | Pages |
| `ts/` | the first overview again, chunked 4096 days × 8 × 8 for point time series | Pages |

### Choosing overview levels

`--factors` sets the overview levels as multiples of the 1 km grid. Each factor must divide the next.
They are fixed once the store exists, so use a new `--repo` path to change them. Measured sizes for
1961–2026 (map copy + time-series copy, which always uses the first factor):

| `--factors` | Size | Notes |
|---|---|---|
| `16` (default) | ~85 MB | Zoomed-out views use 16 km, closer views load the 1 km day from FMI (3 MB) |
| `16 64` | ~90 MB | Adds a 64 km level for very zoomed-out views |
| `8` | ~250 MB | Sharper overview and series |
| `4 16` | ~460 MB | The original layout; one variable per Pages site |
| `32` | ~30 MB | 32 km cells (about 1,000 km²) smooth away coastal and lake effects in series |

Root attributes carry the zarr-conventions `multiscales`, `proj` and `spatial` metadata (written with
topozarr), so zarr-layer needs no configuration, plus `fmi:sources`: the ETag of each source file.

## How updates work

Every run lists the bucket and compares ETags with `fmi:sources`. For each new or changed year it
recomputes that year's references (byte offsets differ between file versions), rewrites them in place,
recomputes the year's overviews from the 1 km data, and commits. FMI rewrites the current-year file every
night (about 22:30 UTC) and occasionally reprocesses the whole archive; both are handled the same way.
Snapshots older than 3 days are expired and garbage-collected.

References are written with the source file's Last-Modified time, and the page opens the store with
`validateChecksums`. If FMI rewrites a file after the last update, its days show blank until the next run
instead of showing wrong data.

Because Pages has no storage of its own, each run first mirrors the published store (listed in
`fmi_tday.icechunk.files.json`), updates it, and redeploys the whole site.

## Setup

1. Push this repository to GitHub.
2. Settings → Pages → Source: **GitHub Actions**.
3. Actions → *Update FMI store and deploy Pages* → **Run workflow**. The first run builds 1961 to today
   (about 72 GB read from FMI's bucket, roughly 15 s per year in testing; allow an hour or more on a
   GitHub runner). If it gets close to the job time limit, run it with `max_years` (for example 30) a few
   times: each run continues where the last one stopped.

After that the schedule runs every 3 hours; runs with nothing new exit in under a minute.

## Run locally

```bash
pip install -r requirements.txt
python update_store.py --repo site/fmi_tday.icechunk --start-year 2020   # a few years, quick
cp web/index.html web/serve.py site/ && python site/serve.py 8000        # http://localhost:8000/
```

`python -m http.server` won't work: the sharded overviews are read with HTTP Range requests.

## Limits to know

- GitHub Pages sites can be at most 1 GB. With the default 16 km level one variable is about 85 MB,
  so several variables fit (one store each, e.g. `site/fmi_tmax.icechunk`); the page shows one store.
- GitHub disables scheduled workflows in public repositories after 60 days without repository
  activity. Deploys don't count, so re-enable it in the Actions tab if that happens, or commit now and then.
- Other variables with files named `<var>_<year>.nc` (Tmin, Tmax, RRday, Snow, Rh, …) should work with
  `--var` and a different `--repo` path, but only Tday was tested. Check `PACK` in the script for the
  int16 scaling of variables outside ±3276.
