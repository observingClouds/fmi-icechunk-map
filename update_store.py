#!/usr/bin/env python3
"""Create or incrementally update an Icechunk store over FMI's daily 1 km grids.

Every variable in the bucket (Tday, Tmin, Tmax, Tgmin, RRday, Snow, Rh, Psea, Globrad, ET0_FAO)
gets its own store, by default site/fmi_<var>.icechunk. Layout of each store:

    0/   virtual references into s3://fmi-gridded-obs-daily-1km, one chunk per day (1 km)
    1/   materialized overview at --factors[0] (default 16 km), int16 packed (VARIABLES gives the
         scale per variable), one chunk per day, 32 days per shard
    2/.. further overviews if more factors are given (e.g. --factors 16 64)
    ts/  the finest overview again, chunked along time for fast point time series
    root attrs: zarr-conventions multiscales/proj/spatial (via topozarr) + per-file
                ETags of the source files ("fmi:sources") used for change detection

Each run lists the bucket, compares ETags with those recorded in the store, and for
every year whose file is new or changed rewrites that year's references and recomputes
its overviews. FMI rewrites the current-year file every night and occasionally
reprocesses the whole archive; both cases are handled the same way. One commit per year;
the time-series copy is brought up to date once per run, because its chunks span decades.

The time axis is daily from 1 January of the first year. Days a file does not cover (ET0_FAO
has April-September only, Tgmin's last two years May-mid-October) get no reference and read
as missing. Each year is padded to 31 December except the newest, which ends at its last day.

GitHub Pages has no persistent storage, so --mirror-from first downloads the currently
published store (listed in <repo>.files.json, written by this script) before updating.

Exit codes: 0 ok, 1 error, 3 store larger than --budget-mb.
"""
from __future__ import annotations

import argparse, base64, datetime as dt, json, os, re, sys, time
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
from virtualizarr.parsers import HDFParser, NetCDF3Parser
from virtualizarr.manifests import ChunkManifest, ManifestArray
from zarr.codecs import ZstdCodec
from zarr.core.metadata.v3 import ArrayV3Metadata
from zarr.core.sync import sync

BUCKET, REGION = "fmi-gridded-obs-daily-1km", "eu-west-1"
PREFIX = f"s3://{BUCKET}/"
DEFAULT_FACTORS = [16]                       # overview levels as cumulative factors of the 1 km grid
I16_FILL = -32768
# Every variable in the bucket -> int16 packing of the overviews (scale_factor, add_offset).
# Ranges seen in the data: temperatures -50..35 degC, RRday 0..~200 mm, Snow 0..~250 cm,
# Rh 0..100 %, Psea ~940..1060 hPa, Globrad 0..~31000 kJ/m2, ET0 0..~8 mm.
VARIABLES = {
    "Tday": (0.1, 0.0), "Tmin": (0.1, 0.0), "Tmax": (0.1, 0.0), "Tgmin": (0.1, 0.0),
    "RRday": (0.01, 0.0), "Snow": (0.1, 0.0), "Rh": (0.1, 0.0), "Psea": (0.1, 1000.0),
    "Globrad": (10.0, 0.0), "ET0_FAO": (0.01, 0.0),
}
TS_CHUNKS = (4096, 8, 8)                     # time-series copy of level 1
SHARD_DAYS = 32                              # overview days per shard object: ~1.5k files for 1961-now, not ~48k
BLOCK_DAYS = 32                              # days read per step when computing overviews
EPOCH = np.datetime64("1970-01-01", "D")

log = lambda *a: print(time.strftime("%H:%M:%S"), *a, flush=True)


# --------------------------------------------------------------------------- source listing
def list_sources(var: str) -> dict[int, dict]:
    """Files named <var>_<year>.nc, any case, optionally with a suffix (ET0_FAO_1981_months_4_to_9.nc)."""
    store = S3Store(BUCKET, region=REGION, skip_signature=True)
    pattern = re.compile(rf"{re.escape(var)}_(\d{{4}})(_[^/]*)?\.nc", re.IGNORECASE)
    out = {}
    for o in obstore.list_with_delimiter(store, prefix=f"Netcdf/{var}/")["objects"]:
        m = pattern.fullmatch(o["path"].rsplit("/", 1)[-1])
        if m:
            if int(m[1]) in out:
                raise RuntimeError(f"two files for {var} {m[1]}: {out[int(m[1])]['path']} and {o['path']}")
            out[int(m[1])] = {
                "path": PREFIX + o["path"], "etag": o["e_tag"], "size": o["size"],
                "last_modified": o["last_modified"].isoformat(),
            }
    if not out:
        sys.exit(f"no files found for {var} under {PREFIX}Netcdf/{var}/")
    return dict(sorted(out.items()))


# --------------------------------------------------------------------------- level 0 (virtual)
def source_fill(attrs: dict) -> np.float32:
    """The file's _FillValue (VirtualiZarr hands it over base64-encoded) or missing_value."""
    fv = attrs.get("_FillValue", attrs.get("missing_value"))
    if isinstance(fv, str):
        fv = np.frombuffer(base64.b64decode(fv), "<f8")[0]
    if fv is None:
        raise RuntimeError("source variable has no _FillValue or missing_value")
    return np.float32(fv)


def day_refs(ma: ManifestArray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Per-day (paths, offsets, lengths) of an uncompressed source array.

    HDF5 files hold one contiguous block, split here into exact per-day byte ranges; NetCDF3
    files (time as record dimension) already come as one chunk per day."""
    entries = list(ma.manifest.dict().values())
    nt, ny, nx = ma.shape
    step = ny * nx * ma.dtype.itemsize
    codecs = [c.__class__.__name__ for c in ma.metadata.codecs]
    if codecs != ["BytesCodec"]:
        raise RuntimeError(f"source is compressed or filtered ({codecs}); per-day references need raw bytes")
    if len(entries) == 1 and entries[0]["length"] == nt * step:
        e = entries[0]
        offsets = e["offset"] + np.arange(nt, dtype=np.uint64) * step
        paths = [e["path"]] * nt
    elif tuple(ma.manifest.shape_chunk_grid) == (nt, 1, 1) and len(entries) == nt and all(e["length"] == step for e in entries):
        by_day = sorted((int(k.split(".")[0]), e) for k, e in ma.manifest.dict().items())
        offsets = np.array([e["offset"] for _, e in by_day], dtype=np.uint64)
        paths = [e["path"] for _, e in by_day]
    else:
        raise RuntimeError(f"source layout changed (chunks={len(entries)} of {ma.chunks}); "
                           "expected one contiguous block or one chunk per day")
    return np.array(paths, dtype=np.dtypes.StringDType()), offsets, np.full(nt, step, dtype=np.uint64)


RENAME = {"time": "time", "northing": "northing", "easting": "easting", "lat": "northing", "lon": "easting"}


def virtual_year(var: str, src: dict, year: int, registry, trim: bool = False) -> tuple[xr.Dataset, np.ndarray]:
    """One year as a virtual dataset on a daily axis from 1 January through 31 December, or through the
    file's last day if trim. Days the file lacks have no reference. Returns it and a mask of days with data."""
    s3 = S3Store(BUCKET, region=REGION, skip_signature=True)
    head = bytes(obstore.get_range(s3, src["path"][len(PREFIX):], start=0, end=4))
    parser = NetCDF3Parser() if head[:3] == b"CDF" else HDFParser()
    probe = open_virtual_dataset(src["path"], registry=registry, parser=parser, loadable_variables=[])
    names = {n: RENAME[n.lower()] for n in probe.variables if n.lower() in RENAME}
    if sorted(names.values()) != ["easting", "northing", "time"]:
        raise RuntimeError(f"{src['path']}: expected time/northing/easting coordinates, found {list(probe.variables)}")
    vds = open_virtual_dataset(src["path"], registry=registry, parser=parser, loadable_variables=list(names))
    vds = vds.rename(names)
    data = [v for v in vds.data_vars if vds[v].dims == ("time", "northing", "easting")]   # 'Tday' until 2024, 'tday' after; 'ET0' in ET0_FAO
    if len(data) != 1:
        raise RuntimeError(f"{src['path']}: expected one (time, northing, easting) variable, found {list(vds.data_vars)}")
    da = vds[data[0]]
    ma, fill = da.data, source_fill(da.attrs)

    jan1 = np.datetime64(f"{year}-01-01")
    days = vds.time.values.astype("datetime64[D]")
    idx = (days - jan1).astype(int)
    full = int((np.datetime64(f"{year + 1}-01-01") - jan1).astype(int))
    keep = (idx >= 0) & (idx < full)          # psea_2010.nc also carries 9 days stamped January 2012
    if not keep.all():
        log(f"  warning: {src['path']}: skipping {int((~keep).sum())} days outside {year}: "
            f"{days[~keep][0]} .. {days[~keep][-1]}")
    idx = idx[keep]
    if not len(idx) or np.any(np.diff(idx) <= 0):
        raise RuntimeError(f"{src['path']}: time axis is not increasing days within {year}")
    n = int(idx[-1]) + 1 if trim else full
    p, o, l = (a[keep] for a in day_refs(ma))
    paths = np.full(n, "", dtype=np.dtypes.StringDType())     # "" = no reference, reads as fill
    offsets, lengths = np.zeros(n, np.uint64), np.zeros(n, np.uint64)
    paths[idx], offsets[idx], lengths[idx] = p, o, l
    _, ny, nx = ma.shape
    manifest = ChunkManifest.from_arrays(paths=paths.reshape(n, 1, 1), offsets=offsets.reshape(n, 1, 1),
                                         lengths=lengths.reshape(n, 1, 1))
    meta = ma.metadata.to_dict() | {
        "shape": [n, ny, nx],
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1, ny, nx]}},
        "fill_value": float(fill),                            # VirtualiZarr misreads the files' _FillValue
    }
    attrs = {k: v for k, v in da.attrs.items() if k in ("units", "long_name")} | {"_FillValue": float(fill)}
    time = xr.Variable("time", (jan1 + np.arange(n).astype("timedelta64[D]")).astype("datetime64[ns]"), attrs={"long_name": "time"},
                       encoding={"units": "days since 1970-01-01", "calendar": "standard", "dtype": "float64"})
    coords = {"time": time}
    for c, std in [("northing", "projection_y_coordinate"), ("easting", "projection_x_coordinate")]:
        coords[c] = xr.Variable(c, vds[c].values, attrs={"units": "m", "standard_name": std})
    out = xr.Dataset({var: xr.Variable(("time", "northing", "easting"),
                                       ManifestArray(metadata=ArrayV3Metadata.from_dict(meta), chunkmanifest=manifest),
                                       attrs=attrs)}, coords=coords)
    have = np.zeros(n, bool); have[idx] = True
    return out, have


def write_level0(session, var: str, vds: xr.Dataset, have: np.ndarray, i0: int, last_modified: dt.datetime) -> None:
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
        for j in np.flatnonzero(~have[:k]):           # a day the new file lacks must not keep an old reference
            sync(session.store.delete(f"0/{var}/c/{i0 + j}/0/0"))
    if k < n:
        tail = vds.isel(time=slice(k, n)).drop_vars([v for v in vds.variables if "time" not in vds[v].dims])
        tail.vz.to_icechunk(session.store, group="0", append_dim="time", **kw)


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
    scale, offset = VARIABLES[var]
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


def update_overviews(session, var: str, i0: int, have: np.ndarray, factors: list[int]) -> None:
    """Recompute the overview levels for days [i0, i0+len(have)); days without data become missing.
    The time-series copy is resized here but filled by update_ts."""
    n = len(have)
    root = zarr.open_group(session.store, mode="a")
    ds0 = xr.open_zarr(session.store, group="0", chunks=None, decode_times=False)
    ensure_overview_arrays(root, var, dict(ds0[var].attrs), ds0, factors)
    names = [str(i + 1) for i in range(len(factors))]
    scale, offset = VARIABLES[var]
    total = ds0.sizes["time"]
    for name in names + ["ts"]:
        for arr in (root[f"{name}/{var}"], root[f"{name}/time"]):
            if arr.shape[0] < total:
                arr.resize((total,) + arr.shape[1:])
        root[f"{name}/time"][i0:i0 + n] = ds0.time.values[i0:i0 + n]

    shape = ds0[var].shape[1:]

    def read(a, b, tries=4):
        out = np.full((b - a,) + shape, np.nan, dtype="f4")
        sel = np.flatnonzero(have[a - i0:b - i0])                   # days without a reference are not read
        if not len(sel):
            return out
        for k in range(tries):
            try:
                v = ds0[var].isel(time=a + sel).values              # NaN where fill
                out[sel] = np.where(v < -1e30, np.nan, v)           # in case a file's fill differs from the array's
                return out
            except Exception as e:                                  # transient network errors
                if k == tries - 1:
                    raise
                log(f"  retry read {a}-{b}: {e}"); time.sleep(5 * (k + 1))

    # Collect the year in memory (a few MB) and write each level once: writing 32-day blocks from
    # 1 January touched two 32-day shards per block and left a stale copy of nearly every shard.
    out = {name: np.empty((n,) + root[f"{name}/{var}"].shape[1:], dtype="i2") for name in names}
    starts = list(range(i0, i0 + n, BLOCK_DAYS))
    with ThreadPoolExecutor(2) as pool:                              # prefetch the next block
        fut = pool.submit(read, starts[0], min(starts[0] + BLOCK_DAYS, i0 + n))
        for j, a in enumerate(starts):
            b = min(a + BLOCK_DAYS, i0 + n)
            block = fut.result()
            if j + 1 < len(starts):
                nb = starts[j + 1]
                fut = pool.submit(read, nb, min(nb + BLOCK_DAYS, i0 + n))
            level, prev = block, 1
            for name, f in zip(names, factors):
                level, prev = coarsen(level, f // prev), f            # each level derived from the previous
                out[name][a - i0:b - i0] = pack(level, scale, offset)
    for name in names:
        root[f"{name}/{var}"][i0:i0 + n] = out[name]


def update_ts(session, var: str, a: int, b: int) -> None:
    """Copy days [a, b) of level 1 into the time-chunked copy. Done once per run, not per year:
    each ts chunk spans 4096 days, so a per-year rewrite would leave dozens of stale copies behind."""
    root = zarr.open_group(session.store, mode="a")
    step = TS_CHUNKS[0] * 4                                          # bounded memory, whole ts chunks per write
    for s in range(a - a % TS_CHUNKS[0], b, step):
        lo, hi = max(s, a), min(s + step, b)
        root[f"ts/{var}"][lo:hi] = root[f"1/{var}"][lo:hi]


def write_root_attrs(session, var: str, sources: dict, factors: list[int], ts_pending: list | None) -> None:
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
    last = max((s["last_day"] for s in sources.values() if "last_day" in s), default=None)
    root.update_attributes(attrs | {"fmi:variable": var, "fmi:sources": sources, "fmi:factors": factors,
                                    "fmi:start": str(EPOCH + np.timedelta64(int(round(float(ds0.time.values[0]))), "D")),
                                    "fmi:last_day": last,              # last day with data, for the page's default date
                                    "fmi:ts_pending": ts_pending})     # [a, b) of days whose ts copy is not written yet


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

    def fetch(u, tries=8):
        """GET with retries; GitHub Pages answers 429 when a big store is mirrored too fast."""
        for k in range(tries):
            try:
                resp = s.get(u, timeout=120)
                if resp.status_code == 404:
                    return resp
                resp.raise_for_status()
                return resp
            except Exception as e:
                if k == tries - 1:
                    raise
                status = getattr(getattr(e, "response", None), "status_code", None)
                wait = min(60, 2 ** k)
                if status == 429:
                    ra = e.response.headers.get("Retry-After", "")
                    wait = max(wait, int(ra) if ra.isdigit() else 10)
                time.sleep(wait)

    r = fetch(url + ".files.json")
    if r.status_code == 404:
        log(f"no published store at {url} (404)")
        return False
    files = r.json()

    def get(item):
        rel, size = item
        dst = repo_path / rel
        if rel.startswith(IMMUTABLE) and dst.exists() and dst.stat().st_size == size:
            return 0                                                # content-addressed: already have it
        resp = fetch(f"{url}/{rel}")
        if resp.status_code == 404 or len(resp.content) != size:
            raise IOError(f"{rel}: listed with {size} bytes, got {resp.status_code} / {len(resp.content)} bytes")
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(resp.content)
        return size

    with ThreadPoolExecutor(6) as pool:
        got = sum(pool.map(get, files))
    listed = {rel for rel, _ in files}
    for p in repo_path.rglob("*"):                                  # drop anything not published
        if p.is_file() and p.relative_to(repo_path).as_posix() not in listed:
            p.unlink()
    files_index(repo_path).write_text(json.dumps(files, separators=(",", ":")))   # the store travels with its listing
    log(f"mirrored {len(files)} files ({got / 1e6:.0f} MB downloaded) from {url}")
    return True


def maintain(repo: ic.Repository, keep_days: float) -> bool:
    """Expire old snapshots and delete what only they used. Returns True if anything was deleted."""
    cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=keep_days)
    expired = repo.expire_snapshots(older_than=cutoff)
    gc = repo.garbage_collect(delete_object_older_than=cutoff)
    log(f"expired {len(expired)} snapshots; gc removed {gc.chunks_deleted} chunks, "
        f"{gc.manifests_deleted} manifests, {gc.snapshots_deleted} snapshots, {gc.bytes_deleted / 1e6:.0f} MB")
    return bool(expired or gc.chunks_deleted or gc.manifests_deleted or gc.snapshots_deleted)


# --------------------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--var", default="Tday", choices=list(VARIABLES))
    ap.add_argument("--repo", type=Path, help="store path (default site/fmi_<var>.icechunk, lower case)")
    ap.add_argument("--start-year", type=int, default=1961, help="first year (default 1961, or the variable's first file)")
    ap.add_argument("--end-year", type=int, help="ignore files after this year")
    ap.add_argument("--max-years", type=int, default=0, help="process at most N changed years this run (0 = all)")
    ap.add_argument("--mirror-from", help="URL of the published repo dir, e.g. https://you.github.io/site/fmi_tday.icechunk")
    ap.add_argument("--mirror-only", action="store_true", help="only download the published store, then stop")
    ap.add_argument("--factors", type=int, nargs="+", default=DEFAULT_FACTORS,
                    help="overview levels as factors of the 1 km grid, e.g. 16 (default) or 16 64; "
                         "the time-series copy uses the first. Fixed once the store exists")
    ap.add_argument("--keep-days", type=float, default=3, help="expire snapshots older than this (days)")
    ap.add_argument("--budget-mb", type=float, default=950, help="fail if the store grows beyond this")
    ap.add_argument("--force-years", type=int, nargs="*", default=[], help="reprocess these years even if unchanged")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    var = args.var
    args.repo = args.repo or Path(f"site/fmi_{var.lower()}.icechunk")

    args.repo.parent.mkdir(parents=True, exist_ok=True)
    published = None
    if args.mirror_from:
        args.repo.mkdir(exist_ok=True)
        published = mirror(args.mirror_from, args.repo)
        if not published and args.mirror_only:
            return 4                                                  # nothing published yet
    if args.mirror_only:
        return 0
    exists = args.repo.exists() and any(args.repo.iterdir())
    if exists and published is False:
        log("using the local store (from the Actions cache) in place of the missing published one")
    repo = open_repo(args.repo, create=not exists)

    available = list_sources(var)
    sources = {y: s for y, s in available.items()
               if y >= args.start_year and (args.end_year is None or y <= args.end_year)}
    try:
        attrs = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs.asdict()
    except zarr.errors.GroupNotFoundError:                            # freshly created repo
        attrs = {}
    recorded = {int(k): v for k, v in attrs.get("fmi:sources", {}).items()}
    ts_pending = attrs.get("fmi:ts_pending")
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
    start = np.datetime64(f"{years[0]}-01-01")
    index = lambda y: int((np.datetime64(f"{y}-01-01") - start).astype(int))
    n_store = zarr.open_group(repo.readonly_session("main").store, mode="r")["0/time"].shape[0] if recorded else 0

    todo = {y for y in years if y in args.force_years
            or recorded.get(y, {}).get("etag") != sources[y]["etag"]
            or recorded.get(y, {}).get("size") != sources[y]["size"]}
    # the newest year ends at its last day; once a newer file exists it is padded to 31 December
    todo |= {y for y in recorded if y in sources and y < years[-1] and index(y + 1) > n_store}
    # a changed year forces nothing else, but years must be written in order the first time
    first_new = next((y for y in years if y not in recorded), None)
    if first_new is not None:
        todo |= {y for y in years if y >= first_new}
    todo = sorted(todo)
    if args.max_years:
        todo = todo[: args.max_years]
    log(f"{var}: {len(years)} source files {years[0]}-{years[-1]}, "
        f"{len(recorded)} recorded, {len(todo)} to process: {todo}"
        + (f"; time-series copy pending for days {ts_pending}" if ts_pending else ""))
    gh_out = os.environ.get("GITHUB_OUTPUT")

    def report(changed: bool) -> None:
        if gh_out:
            Path(gh_out).open("a").write(f"changed={'true' if changed else 'false'}\n")

    if args.dry_run:
        report(False)
        return 0

    registry = ObjectStoreRegistry({PREFIX.rstrip("/"): S3Store(BUCKET, region=REGION, skip_signature=True)})
    srcs = lambda: {str(k): v for k, v in sorted(recorded.items())}
    for y in todo:
        t0 = time.time()
        src = sources[y]
        i0 = index(y)
        vds, have = virtual_year(var, src, y, registry, trim=y == years[-1])   # the newest year stops at its last day
        n = vds.sizes["time"]
        session = repo.writable_session("main")
        write_level0(session, var, vds, have, i0, dt.datetime.fromisoformat(src["last_modified"]))
        update_overviews(session, var, i0, have, args.factors)
        ts_pending = [min(ts_pending[0], i0), max(ts_pending[1], i0 + n)] if ts_pending else [i0, i0 + n]
        day = lambda j: str(np.datetime64(f"{y}-01-01") + np.timedelta64(j, "D"))
        recorded[y] = {k: src[k] for k in ("etag", "size", "last_modified")} | {
            "first_day": day(int(np.flatnonzero(have)[0])), "last_day": day(int(np.flatnonzero(have)[-1]))}
        write_root_attrs(session, var, srcs(), args.factors, ts_pending)
        sid = session.commit(f"{var} {y}: {int(have.sum())} days from {src['path'].rsplit('/', 1)[-1]} {src['etag']}",
                             metadata={"year": y, "etag": src["etag"], "days": int(have.sum())})
        log(f"{y}: {int(have.sum())} of {n} days, commit {sid}, {time.time() - t0:.0f}s")

    if ts_pending:
        t0 = time.time()
        session = repo.writable_session("main")
        n_now = zarr.open_group(session.store, mode="r")[f"ts/{var}"].shape[0]
        update_ts(session, var, ts_pending[0], min(ts_pending[1], n_now))
        write_root_attrs(session, var, srcs(), args.factors, None)
        session.commit(f"{var}: time-series copy for days {ts_pending[0]}-{ts_pending[1]}")
        log(f"time-series copy for days {ts_pending}, {time.time() - t0:.0f}s")

    # Every run, not only runs with new data: stores that never change (ET0_FAO, Tgmin) still need their
    # build leftovers collected. The index is written even when nothing changed, to hand the store on.
    cleaned = maintain(repo, args.keep_days)
    # a store that exists here but not on the site (e.g. built by a run that never deployed) must be deployed
    report(bool(todo or ts_pending or cleaned or (exists and published is False)))
    total = write_files_index(args.repo)
    log(f"store size {total / 1e6:.0f} MB (budget {args.budget_mb:.0f} MB)")
    return 3 if total / 1e6 > args.budget_mb else 0


if __name__ == "__main__":
    sys.exit(main())
