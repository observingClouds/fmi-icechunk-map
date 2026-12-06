#!/usr/bin/env python3
"""Create or incrementally update an Icechunk store over FMI's daily 1 km grids.

Layout of the store (one variable per store):

    0/   virtual references into s3://fmi-gridded-obs-daily-1km, one chunk per day (1 km)
    1/   materialized overview at --factors[0] (default 16 km), int16 packed (scale 0.1),
         one chunk per day, 32 days per shard
    2/.. further overviews if more factors are given (e.g. --factors 16 64)
    ts/  the finest overview again, chunked along time for fast point time series
    root attrs: zarr-conventions multiscales/proj/spatial (via topozarr) + per-file
                ETags of the source files ("fmi:sources") used for change detection

Each run lists the bucket, compares ETags with those recorded in the store, and for
every year whose file is new or changed rewrites that year's references and recomputes
its overviews. FMI rewrites the current-year file every night and occasionally
reprocesses the whole archive; both cases are handled the same way. One commit per year.

GitHub Pages has no persistent storage, so --mirror-from first downloads the currently
published store (listed in <repo>.files.json, written by this script) before updating.

Exit codes: 0 ok, 1 error, 3 store larger than --budget-mb.
"""
from __future__ import annotations

import argparse, datetime as dt, json, os, sys, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import xarray as xr
import zarr
import icechunk as ic
import obstore
from obstore.store import S3Store
from obspec_utils.registry import ObjectStoreRegistry
from virtualizarr import open_virtual_dataset
from virtualizarr.parsers import HDFParser
from virtualizarr.manifests import ChunkManifest, ManifestArray
from zarr.codecs import ZstdCodec
from zarr.core.metadata.v3 import ArrayV3Metadata

BUCKET, REGION = "fmi-gridded-obs-daily-1km", "eu-west-1"
PREFIX = f"s3://{BUCKET}/"
SRC_FILL = np.float32(-1.175494e38)          # _FillValue in the NetCDF files (VirtualiZarr misreads it)
DEFAULT_FACTORS = [16]                       # overview levels as cumulative factors of the 1 km grid
I16_FILL = -32768
PACK = {"Psea": (0.1, 1000.0)}               # (scale_factor, add_offset); default (0.1, 0.0)
TS_CHUNKS = (4096, 8, 8)                     # time-series copy of level 2
SHARD_DAYS = 32                              # overview days per shard object: ~1.5k files for 1961-now, not ~48k
BLOCK_DAYS = 32                              # days read per step when computing overviews
EPOCH = np.datetime64("1970-01-01", "D")

log = lambda *a: print(time.strftime("%H:%M:%S"), *a, flush=True)


# --------------------------------------------------------------------------- source listing
def list_sources(var: str) -> dict[int, dict]:
    store = S3Store(BUCKET, region=REGION, skip_signature=True)
    out = {}
    for o in obstore.list_with_delimiter(store, prefix=f"Netcdf/{var}/")["objects"]:
        name = o["path"].rsplit("/", 1)[-1]
        stem = f"{var.lower()}_"
        if name.startswith(stem) and name.endswith(".nc") and name[len(stem):-3].isdigit():
            out[int(name[len(stem):-3])] = {
                "path": PREFIX + o["path"], "etag": o["e_tag"], "size": o["size"],
                "last_modified": o["last_modified"].isoformat(),
            }
    if not out:
        sys.exit(f"no files found for {var} under {PREFIX}Netcdf/{var}/")
    return dict(sorted(out.items()))


# --------------------------------------------------------------------------- level 0 (virtual)
def split_contiguous(ma: ManifestArray) -> ManifestArray:
    """Uncompressed contiguous HDF5 dataset -> one virtual chunk per time step (exact byte ranges)."""
    entries = list(ma.manifest.dict().values())
    nt, ny, nx = ma.shape
    step = ny * nx * ma.dtype.itemsize
    codecs = [c.__class__.__name__ for c in ma.metadata.codecs]
    if len(entries) != 1 or codecs != ["BytesCodec"] or entries[0]["length"] != nt * step:
        raise RuntimeError(f"source layout changed (chunks={len(entries)}, codecs={codecs}); "
                           "per-day splitting assumes one uncompressed contiguous block")
    e = entries[0]
    manifest = ChunkManifest.from_arrays(
        paths=np.full((nt, 1, 1), e["path"], dtype=np.dtypes.StringDType()),
        offsets=(e["offset"] + np.arange(nt, dtype=np.uint64) * step).reshape(nt, 1, 1),
        lengths=np.full((nt, 1, 1), step, dtype=np.uint64),
    )
    meta = ma.metadata.to_dict() | {
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1, ny, nx]}},
        "fill_value": float(SRC_FILL),
    }
    return ManifestArray(metadata=ArrayV3Metadata.from_dict(meta), chunkmanifest=manifest)


def virtual_year(var: str, src: dict, year: int, registry) -> xr.Dataset:
    vds = open_virtual_dataset(src["path"], registry=registry, parser=HDFParser(),
                               loadable_variables=["time", "northing", "easting", "crs"])
    name = next((v for v in vds.data_vars if v.lower() == var.lower()), None)   # 'Tday' until 2024, 'tday' after
    if name is None:
        raise RuntimeError(f"{src['path']}: no variable matching {var!r} in {list(vds.data_vars)}")
    vds = vds.rename({name: var}) if name != var else vds
    da = vds[var]
    attrs = {k: v for k, v in da.attrs.items() if k != "_FillValue"} | {"_FillValue": float(SRC_FILL)}
    vds[var] = xr.Variable(da.dims, split_contiguous(da.data), attrs=attrs)
    days = vds.time.values.astype("datetime64[D]")
    expect = np.datetime64(f"{year}-01-01") + np.arange(len(days))
    if not np.array_equal(days, expect):
        raise RuntimeError(f"{src['path']}: time axis is not consecutive days from {year}-01-01")
    return vds


def write_level0(session, vds: xr.Dataset, i0: int, last_modified: dt.datetime) -> None:
    """Write a year's references at time index i0: overwrite what exists, append the rest."""
    root = zarr.open_group(session.store, mode="a")
    n_existing = root["0/time"].shape[0] if "0" in root else 0
    n = vds.sizes["time"]
    if i0 > n_existing:
        raise RuntimeError(f"gap in time axis: store has {n_existing} days, year starts at index {i0}")
    k = min(n, n_existing - i0)                       # days that overwrite existing ones
    kw = dict(last_updated_at=last_modified)          # readers fail loudly if FMI rewrites the file later
    if n_existing == 0:
        vds.vz.to_icechunk(session.store, group="0", **kw)
        return
    if k > 0:
        part = vds.isel(time=slice(0, k)).drop_vars([v for v in vds.variables if "time" not in vds[v].dims])
        part.vz.to_icechunk(session.store, group="0", region={"time": slice(i0, i0 + k)}, **kw)
    if k < n:
        vds.isel(time=slice(k, n)).vz.to_icechunk(session.store, group="0", append_dim="time", **kw)


# --------------------------------------------------------------------------- overviews
def coarsen(a: np.ndarray, f: int) -> np.ndarray:
    """NaN-aware block mean over the last two axes, trimming the remainder (like topozarr)."""
    t, ny, nx = a.shape
    b = a[:, : ny // f * f, : nx // f * f].reshape(t, ny // f, f, nx // f, f)
    with np.errstate(invalid="ignore"), __import__("warnings").catch_warnings():
        __import__("warnings").simplefilter("ignore", RuntimeWarning)
        return np.nanmean(b, axis=(2, 4)).astype("f4")


def pack(a: np.ndarray, scale: float, offset: float) -> np.ndarray:
    q = np.round((a - offset) / scale)
    bad = np.isfinite(q) & ((q < -32767) | (q > 32767))
    if bad.any():
        log(f"  warning: {bad.sum()} values outside int16 range were clipped")
    return np.where(np.isfinite(q), np.clip(q, -32767, 32767), I16_FILL).astype("i2")


def ensure_overview_arrays(root: zarr.Group, var: str, src_attrs: dict, ds0: xr.Dataset, factors: list[int]) -> None:
    scale, offset = PACK.get(var, (0.1, 0.0))
    var_attrs = {k: src_attrs[k] for k in ("units", "long_name") if k in src_attrs} | {
        "_FillValue": I16_FILL, "scale_factor": scale, "add_offset": offset}
    dx = float(ds0.easting[1] - ds0.easting[0]); dy = float(ds0.northing[1] - ds0.northing[0])
    x_edge = float(ds0.easting[0]) - dx / 2; y_edge = float(ds0.northing[0]) - dy / 2
    levels = [(str(i + 1), f, None) for i, f in enumerate(factors)] + [("ts", factors[0], TS_CHUNKS)]
    for name, f, chunks in levels:
        if name in root and var in root[name]:
            continue
        g = root.require_group(name)
        y = ds0.northing.values[: ds0.sizes["northing"] // f * f].reshape(-1, f).mean(1)
        x = ds0.easting.values[: ds0.sizes["easting"] // f * f].reshape(-1, f).mean(1)
        for cname, vals, std in [("northing", y, "projection_y_coordinate"), ("easting", x, "projection_x_coordinate")]:
            c = g.create_array(cname, shape=vals.shape, dtype="f8", dimension_names=[cname],
                               attributes={"units": "m", "standard_name": std}, overwrite=True)
            c[:] = vals
        g.create_array("time", shape=(0,), chunks=(4096,), dtype="f8", dimension_names=["time"],
                       attributes={"units": "days since 1970-01-01", "calendar": "standard"}, overwrite=True)
        geo = {"spatial:transform": [f * dx, 0.0, x_edge, 0.0, f * dy, y_edge],   # lets clients map lon/lat to cells
               "spatial:shape": [len(y), len(x)], "fmi:factor": f}
        g.create_array(var, shape=(0, len(y), len(x)), chunks=chunks or (1, len(y), len(x)), dtype="i2",
                       shards=None if chunks else (SHARD_DAYS, len(y), len(x)),
                       fill_value=I16_FILL, compressors=ZstdCodec(level=9),
                       dimension_names=["time", "northing", "easting"], attributes=var_attrs | geo, overwrite=True)


def update_overviews(session, var: str, i0: int, n: int, factors: list[int]) -> None:
    """Recompute overview levels and the time-series copy for days [i0, i0+n)."""
    root = zarr.open_group(session.store, mode="a")
    ds0 = xr.open_zarr(session.store, group="0", chunks=None, decode_times=False)
    ensure_overview_arrays(root, var, dict(ds0[var].attrs), ds0, factors)
    names = [str(i + 1) for i in range(len(factors))]
    scale, offset = PACK.get(var, (0.1, 0.0))
    total = ds0.sizes["time"]
    for name in names + ["ts"]:
        for arr in (root[f"{name}/{var}"], root[f"{name}/time"]):
            if arr.shape[0] < total:
                arr.resize((total,) + arr.shape[1:])
        root[f"{name}/time"][i0:i0 + n] = ds0.time.values[i0:i0 + n]

    def read(a, b, tries=4):
        for k in range(tries):
            try:
                return ds0[var].isel(time=slice(a, b)).values      # NaN where fill
            except Exception as e:                                  # transient network errors
                if k == tries - 1:
                    raise
                log(f"  retry read {a}-{b}: {e}"); time.sleep(5 * (k + 1))

    starts = list(range(i0, i0 + n, BLOCK_DAYS))
    ts = np.empty((n,) + root[f"ts/{var}"].shape[1:], dtype="i2")   # written once: its chunks span years
    with ThreadPoolExecutor(2) as pool:                              # prefetch the next block
        fut = pool.submit(read, starts[0], min(starts[0] + BLOCK_DAYS, i0 + n))
        for j, a in enumerate(starts):
            b = min(a + BLOCK_DAYS, i0 + n)
            block = fut.result()
            if j + 1 < len(starts):
                nb = starts[j + 1]
                fut = pool.submit(read, nb, min(nb + BLOCK_DAYS, i0 + n))
            level, prev = block, 1
            for k, (name, f) in enumerate(zip(names, factors)):
                level, prev = coarsen(level, f // prev), f            # each level derived from the previous
                packed = pack(level, scale, offset)
                root[f"{name}/{var}"][a:b] = packed
                if k == 0:
                    ts[a - i0:b - i0] = packed
    root[f"ts/{var}"][i0:i0 + n] = ts


def write_root_attrs(session, var: str, sources: dict, factors: list[int]) -> None:
    import xproj  # noqa: F401  (registers .proj)
    from topozarr import create_pyramid
    root = zarr.open_group(session.store, mode="a")
    ds0 = xr.open_zarr(session.store, group="0", chunks=None, decode_times=False)
    tmpl = xr.Dataset({var: (("time", "northing", "easting"),
                             np.zeros((1, ds0.sizes["northing"], ds0.sizes["easting"]), "f4"))},
                      coords={"northing": ds0.northing.values, "easting": ds0.easting.values, "time": [0.0]})
    tmpl = tmpl.proj.assign_crs(spatial_ref="EPSG:3067")
    pyr = create_pyramid(tmpl, factors=[1] + factors, x_dim="easting", y_dim="northing")
    attrs = json.loads(json.dumps(pyr.attrs, default=float))
    for lvl in attrs["multiscales"]["layout"]:                     # our arrays must match the declared shapes
        if lvl["asset"] != "0":
            got = list(root[f"{lvl['asset']}/{var}"].shape[1:]) if f"{lvl['asset']}" in root else None
            if got is not None and got != lvl["spatial:shape"]:
                raise RuntimeError(f"level {lvl['asset']} shape {got} != declared {lvl['spatial:shape']}")
    root.update_attributes(attrs | {"fmi:variable": var, "fmi:sources": sources, "fmi:factors": factors,
                                    "fmi:start": str(EPOCH + np.timedelta64(int(round(float(ds0.time.values[0]))), "D"))})


# --------------------------------------------------------------------------- repo, mirror, maintenance
def open_repo(path: Path, create: bool) -> ic.Repository:
    config = ic.RepositoryConfig.default()
    config.set_virtual_chunk_container(ic.VirtualChunkContainer(PREFIX, ic.s3_store(region=REGION, anonymous=True)))
    config.storage = ic.StorageSettings(retries=ic.StorageRetriesSettings(max_tries=10))
    split = {ic.ManifestSplitCondition.AnyArray(): {ic.ManifestSplitDimCondition.DimensionName("time"): 366}}
    config.manifest = ic.ManifestConfig(splitting=ic.ManifestSplittingConfig.from_dict(split))
    creds = ic.containers_credentials({PREFIX: ic.s3_anonymous_credentials()})
    storage = ic.local_filesystem_storage(str(path))
    if create:
        return ic.Repository.create(storage, config, authorize_virtual_chunk_access=creds)
    return ic.Repository.open(storage, config, authorize_virtual_chunk_access=creds)


IMMUTABLE = ("chunks/", "manifests/", "snapshots/", "transactions/")


def files_index(repo_path: Path) -> Path:
    return repo_path.with_name(repo_path.name + ".files.json")


def write_files_index(repo_path: Path) -> int:
    files = sorted((p.relative_to(repo_path).as_posix(), p.stat().st_size)
                   for p in repo_path.rglob("*") if p.is_file())
    files_index(repo_path).write_text(json.dumps(files, separators=(",", ":")))
    return sum(s for _, s in files)


def mirror(url: str, repo_path: Path) -> bool:
    """Download the published store. Returns False if nothing is published yet (HTTP 404)."""
    import requests
    url = url.rstrip("/")
    s = requests.Session()
    r = s.get(url + ".files.json", timeout=60)
    if r.status_code == 404:
        log(f"no published store at {url} (404), starting fresh")
        return False
    r.raise_for_status()
    files = r.json()

    def get(item):
        rel, size = item
        dst = repo_path / rel
        if rel.startswith(IMMUTABLE) and dst.exists() and dst.stat().st_size == size:
            return 0                                                # content-addressed: already have it
        for k in range(5):
            try:
                resp = s.get(f"{url}/{rel}", timeout=120)
                resp.raise_for_status()
                if len(resp.content) != size:
                    raise IOError(f"size mismatch for {rel}")
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.write_bytes(resp.content)
                return size
            except Exception:
                if k == 4:
                    raise
                time.sleep(2 ** k)

    with ThreadPoolExecutor(16) as pool:
        got = sum(pool.map(get, files))
    listed = {rel for rel, _ in files}
    for p in repo_path.rglob("*"):                                  # drop anything not published
        if p.is_file() and p.relative_to(repo_path).as_posix() not in listed:
            p.unlink()
    log(f"mirrored {len(files)} files ({got / 1e6:.0f} MB downloaded) from {url}")
    return True


def maintain(repo: ic.Repository, keep_days: float) -> None:
    cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=keep_days)
    expired = repo.expire_snapshots(older_than=cutoff)
    gc = repo.garbage_collect(delete_object_older_than=cutoff)
    log(f"expired {len(expired)} snapshots; gc removed {gc.chunks_deleted} chunks, "
        f"{gc.manifests_deleted} manifests, {gc.snapshots_deleted} snapshots, {gc.bytes_deleted / 1e6:.0f} MB")


# --------------------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--repo", type=Path, default=Path("site/fmi_tday.icechunk"))
    ap.add_argument("--var", default="Tday")
    ap.add_argument("--start-year", type=int, default=1961)
    ap.add_argument("--end-year", type=int, help="ignore files after this year")
    ap.add_argument("--max-years", type=int, default=0, help="process at most N changed years this run (0 = all)")
    ap.add_argument("--mirror-from", help="URL of the published repo dir, e.g. https://you.github.io/site/fmi_tday.icechunk")
    ap.add_argument("--factors", type=int, nargs="+", default=DEFAULT_FACTORS,
                    help="overview levels as factors of the 1 km grid, e.g. 16 (default) or 16 64; "
                         "the time-series copy uses the first. Fixed once the store exists")
    ap.add_argument("--keep-days", type=float, default=3, help="expire snapshots older than this (days)")
    ap.add_argument("--budget-mb", type=float, default=950, help="fail if the store grows beyond this")
    ap.add_argument("--force-years", type=int, nargs="*", default=[], help="reprocess these years even if unchanged")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    args.repo.parent.mkdir(parents=True, exist_ok=True)
    if args.mirror_from:
        args.repo.mkdir(exist_ok=True)
        mirror(args.mirror_from, args.repo)
    exists = args.repo.exists() and any(args.repo.iterdir())
    repo = open_repo(args.repo, create=not exists)

    sources = {y: s for y, s in list_sources(args.var).items()
               if y >= args.start_year and (args.end_year is None or y <= args.end_year)}
    try:
        attrs = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs.asdict()
    except zarr.errors.GroupNotFoundError:                            # freshly created repo
        attrs = {}
    recorded = {int(k): v for k, v in attrs.get("fmi:sources", {}).items()}
    f = args.factors
    if f[0] < 2 or any(b % a or b <= a for a, b in zip(f, f[1:])):
        raise SystemExit(f"--factors must increase and each must divide the next, e.g. 16 or 16 64 (got {f})")
    if recorded and attrs.get("fmi:factors", [4, 16]) != f:
        raise SystemExit(f"store was built with --factors {attrs.get('fmi:factors', [4, 16])}, not {f}; "
                         "use a new --repo path to change levels")
    if recorded and min(recorded) != min(sources):
        raise SystemExit(f"store starts in {min(recorded)} but --start-year selects {min(sources)}")
    years = list(sources)
    if years != list(range(years[0], years[-1] + 1)):
        raise SystemExit(f"missing years in bucket: {sorted(set(range(years[0], years[-1] + 1)) - set(years))}")

    todo = [y for y in years if y in args.force_years
            or recorded.get(y, {}).get("etag") != sources[y]["etag"]
            or recorded.get(y, {}).get("size") != sources[y]["size"]]
    # a changed year forces nothing else, but years must be written in order the first time
    first_new = next((y for y in years if y not in recorded), None)
    if first_new is not None:
        todo = sorted(set(todo) | {y for y in years if y >= first_new})
    if args.max_years:
        todo = todo[: args.max_years]
    log(f"{args.var}: {len(years)} source files {years[0]}-{years[-1]}, "
        f"{len(recorded)} recorded, {len(todo)} to process: {todo}")
    gh_out = os.environ.get("GITHUB_OUTPUT")
    if gh_out:
        Path(gh_out).open("a").write(f"changed={'true' if todo else 'false'}\n")
    if args.dry_run or not todo:
        return 0

    registry = ObjectStoreRegistry({PREFIX.rstrip("/"): S3Store(BUCKET, region=REGION, skip_signature=True)})
    start = np.datetime64(f"{years[0]}-01-01")
    for y in todo:
        t0 = time.time()
        src = sources[y]
        vds = virtual_year(args.var, src, y, registry)
        i0 = int((np.datetime64(f"{y}-01-01") - start).astype(int))
        n = vds.sizes["time"]
        session = repo.writable_session("main")
        write_level0(session, vds, i0, dt.datetime.fromisoformat(src["last_modified"]))
        update_overviews(session, args.var, i0, n, args.factors)
        recorded[y] = {k: src[k] for k in ("etag", "size", "last_modified")}
        write_root_attrs(session, args.var, {str(k): v for k, v in sorted(recorded.items())}, args.factors)
        sid = session.commit(f"{args.var} {y}: {n} days from {src['path'].rsplit('/', 1)[-1]} {src['etag']}",
                             metadata={"year": y, "etag": src["etag"], "days": n})
        log(f"{y}: {n} days, commit {sid}, {time.time() - t0:.0f}s")

    maintain(repo, args.keep_days)
    total = write_files_index(args.repo)
    log(f"store size {total / 1e6:.0f} MB (budget {args.budget_mb:.0f} MB)")
    return 3 if total / 1e6 > args.budget_mb else 0


if __name__ == "__main__":
    sys.exit(main())
