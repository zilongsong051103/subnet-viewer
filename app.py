"""Subnet Viewer: a small web app showing live stats for a Bittensor subnet.

For one subnet it reports:
  * alpha price and registration fee, each with the change over ~24h. The old
    value is read from the chain at the block 24h back, so no history is stored.
  * the share of miner emission the chain burned (sent to the owner's hotkeys).
  * the top miners by estimated daily emission, valued in TAO, plus the
    total emission paid to all miners.
  * the owner coldkey's free TAO balance and its locked stake on the subnet.

Run:  .venv/bin/python app.py      (then open http://127.0.0.1:8000)
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import ipaddress
import hmac
import json
import os
import re
import secrets
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
import urllib.request
from urllib.parse import urlsplit

import bittensor as bt
from bittensor import sp_core
from bittensor._generated import storage
from bittensor._generated.runtime_apis import SubnetInfoRuntimeApi
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi import Path as PathParam
from fastapi.responses import FileResponse, RedirectResponse
from pydantic import BaseModel, Field

NETWORK = os.environ.get("BT_NETWORK", "finney")
BLOCKS_PER_DAY = 7200  # 12 s blocks
RAO_PER_UNIT = 1_000_000_000
FIXED_ONE = 1 << 32  # MinerBurned is a U96F32 fixed-point fraction: 2**32 == 100%
SUMMARY_TTL = 30  # seconds; the chain only changes every 12 s anyway
SUBNET_LIST_TTL = 120  # the list carries prices now, so keep it fairly fresh
OPTIONAL_READ_TIMEOUT = 20  # archive reads can be slow; don't hold the page hostage
PRICE_HISTORY_DAYS = 7
PRICE_HISTORY_POINTS = 25  # ~every 6.7h; the archive node drops reads past ~30 in a burst
PRICE_HISTORY_TTL = 1800  # 30 min: a week-long line barely moves intra-day, and each build is slow
PRICE_HISTORY_CONCURRENCY = 6  # few at a time: the public archive drops bursts, so stay polite
PRICE_HISTORY_READ_TIMEOUT = 20  # per attempt
PRICE_HISTORY_RETRIES = 3  # the archive is flaky; retry a dropped point before giving up
PRICE_HISTORY_WARM_INTERVAL = 1200  # 20 min: rebuild the shared history before its cache expires
BURN_SNAPSHOT_MIN_STEP = 300  # metagraph snapshots at most every 300 blocks (24/day) for a short immunity period
BURN_HISTORY_TTL = 600  # 10 min: the registration fee moves slowly, and each build is a burst of reads
TAO_PRICE_TTL = 60  # the nav bar's TAO/USD price: a minute is plenty, and keeps us polite to the APIs
TMC_LOGOS_TTL = 6 * 3600  # TaoMarketCap's saved subnet logos change rarely
TMC_LOGOS_PAGE = "https://taomarketcap.com/subnets/1"  # any of its pages carries the whole subnet list
REG_HISTORY_DAYS = 30
REG_HISTORY_TTL = 1800  # 30 min for the daily counts; the snapshots behind them are kept far longer
REG_SNAPSHOT_MAX = 130  # cap per subnet; below ~1,700 blocks of immunity the counts become a floor
REG_TIME_ANCHOR_STEP = 5 * BLOCKS_PER_DAY  # chain timestamps every ~5 days; times in between are interpolated
REG_FILL_CONCURRENCY = 2  # background snapshot reads in flight: the archive rations historical work
REG_CACHE_DIR = Path(os.environ.get("REG_CACHE_DIR", Path(__file__).parent / ".cache" / "registrations"))
STATIC_DIR = Path(__file__).parent / "static"

_cache: dict[object, tuple[float, object]] = {}


async def cached(key, ttl, fetch):
    hit = _cache.get(key)
    if hit and hit[0] > time.monotonic():
        return hit[1]
    value = await fetch()
    _cache[key] = (time.monotonic() + ttl, value)
    return value


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Fork the wallet generators before connecting to the chain: the process is
    # still single-threaded here, which is the safe moment to fork.
    pool = ProcessPoolExecutor(max_workers=GENERATOR_WORKERS) if SEED_LAB_PASSWORD else None
    app.state.generators = pool
    if pool:
        await asyncio.gather(*(asyncio.get_running_loop().run_in_executor(pool, generate_wallets, 1)
                               for _ in range(GENERATOR_WORKERS)))  # start them now, not mid-hunt
    # One connection for the app's lifetime. The SDK reconnects on drops and
    # retries reads of pruned (old) state against archive nodes on its own.
    async with bt.Subtensor(NETWORK) as client:
        app.state.client = client
        warmer = asyncio.create_task(warm_price_history(client))  # keep the 7-day graphs ready
        labeler = asyncio.create_task(ip_labels.run(visitors))  # VPN / mobile / ... for each visitor
        try:
            yield
        finally:
            warmer.cancel()
            labeler.cancel()
            await hunt.stop()  # don't leave a hunt holding the connection open
            await golden.stop()
            visitors.save()
            if pool:
                pool.shutdown(wait=False, cancel_futures=True)


app = FastAPI(title="Subnet Viewer", lifespan=lifespan)


# Served over HTTPS by Caddy in front (see the deploy notes). With PUBLIC_URL set, a
# plain-http visit from outside, e.g. to http://<ip>:8000, is sent to the HTTPS address
# so a password or seed phrase never crosses the network unencrypted. Caddy and the
# Cloudflare tunnel reach the app over loopback with X-Forwarded-Proto: https, which
# uvicorn trusts from 127.0.0.1, so they arrive as https; local tools on 127.0.0.1 pass.
PUBLIC_URL = os.environ.get("PUBLIC_URL", "").rstrip("/")


@app.middleware("http")
async def https_only(request: Request, call_next):
    client = request.client.host if request.client else ""
    if PUBLIC_URL and request.url.scheme == "http" and client not in ("127.0.0.1", "::1"):
        query = f"?{request.url.query}" if request.url.query else ""
        return RedirectResponse(f"{PUBLIC_URL}{request.url.path}{query}", status_code=308)
    return await call_next(request)


# ---- Visitors ---------------------------------------------------------------------
VISITORS_FILE = Path(os.environ.get("VISITORS_FILE", Path.home() / ".subnet-viewer" / "visitors.json"))
VISITORS_MAX = 2000  # addresses kept; the longest-unseen go first
VISITOR_ONLINE_SECONDS = 180  # an open dashboard calls in at least once a minute
VISITOR_PAGES = {"/": "dashboard_views", "/seed-lab": "seed_lab_views"}


class Visitors:
    """Who uses the dashboard, by IP address, for Seed Lab's Management tab.

    Per address: first and last seen, page loads, requests, Seed Lab logins (and
    failed ones), and the last browser it came with. Only the dashboard's own traffic
    counts — its pages and API calls, not scanners probing for /wp-login.php — and
    loopback is left out: that is this server itself (Caddy forwards each visitor's
    own address, which uvicorn trusts from 127.0.0.1). Kept in memory and saved to an
    owner-only file at most every 30 seconds, so a restart keeps the list.
    """

    def __init__(self, path: Path):
        self.path = path
        self.by_ip: dict[str, dict] = {}
        self.dirty = False
        self.saved_at = 0.0
        try:
            self.by_ip = {v["ip"]: v for v in json.loads(path.read_text()).get("visitors", [])}
        except FileNotFoundError:
            pass
        except Exception as e:  # unreadable: start afresh rather than refuse to run
            print(f"visitors: ignoring {path}: {e}")

    def record(self, request: Request, status: int) -> None:
        ip = request.client.host if request.client else ""
        path = request.url.path
        if not ip or ip in ("127.0.0.1", "::1") or not (path in VISITOR_PAGES or path.startswith("/api/")):
            return
        now = time.time()
        v = self.by_ip.get(ip)
        if v is None:
            if len(self.by_ip) >= VISITORS_MAX:
                del self.by_ip[min(self.by_ip.values(), key=lambda x: x["last_seen"])["ip"]]
            v = self.by_ip[ip] = {
                "ip": ip, "first_seen": now, "last_seen": now, "requests": 0, "dashboard_views": 0,
                "seed_lab_views": 0, "seed_lab_logins": 0, "failed_logins": 0, "user_agent": "",
            }
        v["last_seen"] = now
        v["requests"] += 1
        # A page load: the page itself was served (not /seed-lab's 303 to the login box).
        if request.method == "GET" and path in VISITOR_PAGES and status == 200:
            v[VISITOR_PAGES[path]] += 1
        if path == "/api/seed-lab/login" and request.method == "POST":
            if status < 300:
                v["seed_lab_logins"] += 1
            elif status == 401:
                v["failed_logins"] += 1
        if agent := request.headers.get("user-agent", "")[:300]:
            v["user_agent"] = agent
        self.dirty = True
        if now - self.saved_at > 30:
            self.save()

    def save(self) -> None:
        if not self.dirty:
            return
        self.dirty, self.saved_at = False, time.time()
        try:
            self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".tmp")
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w") as f:
                json.dump({"visitors": list(self.by_ip.values())}, f)
            os.replace(tmp, self.path)
        except OSError as e:
            print(f"visitors: couldn't save {self.path}: {e}")

    def listing(self) -> list[dict]:
        return sorted(self.by_ip.values(), key=lambda v: v["last_seen"], reverse=True)


visitors = Visitors(VISITORS_FILE)


# ---- What kind of connection each visitor uses ------------------------------------
IP_LABELS_FILE = Path(os.environ.get("IP_LABELS_FILE", Path.home() / ".subnet-viewer" / "ip-labels.json"))
PROXYCHECK_KEY = os.environ.get("PROXYCHECK_KEY", "")  # optional: a free account raises the daily allowance
IP_LABEL_TTL = 30 * 86400  # look an address up again after a month: VPN and hosting ranges move
IP_LABEL_BATCH = 20


class IpLabels:
    """Each visitor address's connection type, from proxycheck.io: VPN, Tor, other
    proxy, Hosting, Wireless (mobile), Residential or Business, with the provider and
    place. The owner chose this service; visitor addresses go to it and nothing else
    does. Each address is looked up once and kept for a month in an owner-only file.
    Without a key the daily allowance is small (about 100), so people who opened a
    page go first, most recently seen first, and the rest wait for the next day.
    """

    def __init__(self, path: Path):
        self.path = path
        self.by_ip: dict[str, dict] = {}
        self.paused_until = 0.0
        self.note = ""  # why lookups are paused, for the Management tab
        try:
            self.by_ip = json.loads(path.read_text())
        except FileNotFoundError:
            pass
        except Exception as e:
            print(f"ip labels: ignoring {path}: {e}")

    def get(self, ip: str) -> dict | None:
        return self.by_ip.get(ip)

    def _due(self, ip: str, now: float) -> bool:
        hit = self.by_ip.get(ip)
        return hit is None or now - hit.get("checked", 0) > IP_LABEL_TTL

    @staticmethod
    def _lookup(ips: list[str]) -> dict:
        query = "vpn=1&asn=1" + (f"&key={PROXYCHECK_KEY}" if PROXYCHECK_KEY else "")
        req = urllib.request.Request(
            f"https://proxycheck.io/v2/?{query}", data=f"ips={','.join(ips)}".encode(),
            headers={"User-Agent": "subnet-viewer", "Content-Type": "application/x-www-form-urlencoded"},
        )
        with urllib.request.urlopen(req, timeout=20) as resp:
            return json.load(resp)

    def _store(self, ip: str, d: dict, now: float) -> None:
        operator = d.get("operator") if isinstance(d.get("operator"), dict) else {}
        self.by_ip[ip] = {
            "checked": now,
            "type": d.get("type"),  # Residential, Wireless, Business, Hosting, VPN, TOR, SOCKS5, ...
            "proxy": d.get("proxy") == "yes",
            "operator": operator.get("name"),  # the VPN provider, when proxycheck knows it
            "provider": d.get("provider"),
            "organisation": d.get("organisation"),
            "asn": d.get("asn"),
            "hostname": d.get("hostname"),
            "country": d.get("country"),
            "isocode": d.get("isocode"),
            "region": d.get("region"),
            "city": d.get("city"),
        }

    def _save(self) -> None:
        try:
            self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".tmp")
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w") as f:
                json.dump(self.by_ip, f)
            os.replace(tmp, self.path)
        except OSError as e:
            print(f"ip labels: couldn't save {self.path}: {e}")

    def _pause_until_tomorrow(self, why: str) -> None:
        # The allowance resets at midnight UTC.
        self.paused_until = (time.time() // 86400 + 1) * 86400 + 300
        self.note = why

    async def run(self, visitors: "Visitors") -> None:
        while True:
            now = time.time()
            if now < self.paused_until:
                await asyncio.sleep(60)
                continue
            listing = visitors.listing()
            # Private or reserved addresses aren't on the internet; nothing to ask about.
            for v in listing:
                with contextlib.suppress(ValueError):
                    if not ipaddress.ip_address(v["ip"]).is_global and v["ip"] not in self.by_ip:
                        self.by_ip[v["ip"]] = {"checked": now, "type": "Private"}
            people = [v for v in listing if v["dashboard_views"] or v["seed_lab_views"]]
            rest = [v for v in listing if not (v["dashboard_views"] or v["seed_lab_views"])]
            todo = [v["ip"] for v in people + rest if self._due(v["ip"], now)][:IP_LABEL_BATCH]
            if not todo:
                self.note = ""
                await asyncio.sleep(30)
                continue
            try:
                result = await asyncio.to_thread(self._lookup, todo)
            except Exception as e:
                code = getattr(e, "code", None)
                if code == 429:
                    self._pause_until_tomorrow("Today's free lookups are used up; more tomorrow")
                else:
                    self.paused_until, self.note = now + 600, f"proxycheck.io unreachable ({type(e).__name__}); retrying"
                continue
            stored = 0
            for ip in todo:
                if isinstance(result.get(ip), dict):
                    self._store(ip, result[ip], now)
                    stored += 1
            if stored:
                self._save()
            if result.get("status") == "denied" or not stored:
                self._pause_until_tomorrow(
                    "Today's free lookups are used up; more tomorrow" if result.get("status") == "denied"
                    else f"proxycheck.io: {result.get('message') or 'no answer'}"
                )
                continue
            self.note = ""
            await asyncio.sleep(5)


ip_labels = IpLabels(IP_LABELS_FILE)


@app.middleware("http")
async def track_visitors(request: Request, call_next):
    response = await call_next(request)
    try:
        visitors.record(request, response.status_code)
    except Exception as e:  # bookkeeping must never break a request
        print(f"visitors: {type(e).__name__}: {e}")
    return response


def text(raw) -> str:
    # Names and symbols come off the chain as lists of UTF-8 bytes.
    if isinstance(raw, str):
        return raw
    return bytes(raw or []).decode("utf-8", "replace")


def web_url(value) -> str | None:
    """A safe http(s) link from a free-text on-chain identity field, or None.

    Owners type these by hand: some leave out the scheme ("lium.io"), some are
    placeholders ("pending...").
    """
    value = text(value).strip() if value else ""
    if not value:
        return None
    if "://" not in value:
        value = "https://" + value
    parts = urlsplit(value)
    if parts.scheme not in ("http", "https"):
        return None
    if not re.fullmatch(r"[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+(:\d+)?", parts.netloc):
        return None
    return value


def pct_change(now: float | None, then: float | None) -> float | None:
    if now is None or not then:
        return None
    return (now - then) / then * 100


async def optional(read):
    """A read the page can do without (24h-ago state, owner account): None if it fails or is slow."""
    try:
        return await asyncio.wait_for(read, OPTIONAL_READ_TIMEOUT)
    except Exception:
        return None


async def nothing():
    return None


def emission_split(owner_pending, server_pending, validator_pending, root_div_pending, owner_cut: float) -> dict:
    """How a block's alpha emission is shared out: owner, validators, miners.

    Read live from the chain's pending-emission buckets — the alpha each side has
    earned but not yet been paid — rather than assumed, because the split is not
    the same on every subnet. The validators' share comes in two parts, kept apart
    here as Taostats shows them: ``vali_root`` is the dividend paid on TAO staked
    from root (``PendingRootAlphaDivs``) and ``vali_alpha`` the dividend on alpha
    staked on the subnet itself (``PendingValidatorEmission``). ``PendingServerEmission``
    is the miners', ``PendingOwnerCut`` the owner's. These accumulate over the tempo
    and reset to zero at each epoch; caught in that brief window with nothing
    pending, fall back to the protocol default — the owner's cut, then the rest
    split evenly with the validators. Returns the four as fractions that sum to 1.
    """
    owner = int(owner_pending)
    miner = int(server_pending)
    vali_alpha = int(validator_pending)
    vali_root = int(root_div_pending)
    total = owner + miner + vali_alpha + vali_root
    if total <= 0:  # just distributed; nothing pending to measure
        rest = (1 - owner_cut) / 2
        return {"owner": owner_cut, "vali_root": 0.0, "vali_alpha": rest, "miner": rest}
    return {
        "owner": owner / total,
        "vali_root": vali_root / total,
        "vali_alpha": vali_alpha / total,
        "miner": miner / total,
    }


def rank_miners(
    graph: dict, price: float, miner_share: float,
    server_per_block: float | None = None, miner_burned: float | None = None,
) -> tuple[list[dict], dict]:
    """Every miner's daily emission, highest first, valued in TAO.

    A miner earns its share of the pool the chain sets aside for miners: the
    subnet's whole alpha emission times the miners' slice of it, divided by the
    miner's weight — the chain's clipped-weight ``consensus`` ranking. That slice
    (``miner_share``) is read live from the chain and is not the same on every
    subnet: SN68 'NOVA' splits a block 18/41/41 owner/validator/miner, while SN41
    'Almanac' gives miners a full half. This is the basis Taostats shows, and it
    is what a miner earns at its current weights. Some subnets never populate
    consensus, though (SN120 'Affine' leaves it all-zero while 254 miners earn),
    so where the whole subnet's consensus is zero the raw ``incentives`` stand in
    — which is what Taostats falls back to.

    Each entry also carries ``recorded_daily_alpha``: the same figure taken from
    the chain's per-neuron ``emission``, which is what it was last paid. The two
    agree on a healthy subnet and part company on one emitting below its
    entitlement. Miners are the ranked neurons (weight above zero); validators
    earn through ``dividends`` and are left out. Incentive sent to the owner's own
    hotkeys is burned, and those entries are marked ``burned``.

    The ``consensus`` field on each entry carries this weight — consensus, or
    incentive where consensus is absent. ``share`` is the part of the miners'
    pool the entry is actually paid, which the Incentive column shows.

    The pool is measured, not assumed: ``server_per_block`` is the alpha the chain
    has set aside for miners per block this epoch (``PendingServerEmission`` over
    the blocks since the last step). It usually equals the subnet's emission times
    ``miner_share``, but not always: SN120 'Affine' sets aside only 90% of its
    nominal emission. Without a measurement (the block right after an epoch) the
    nominal figure stands in.

    A subnet can also burn miner emission outright: ``miner_burned`` (the chain's
    ``MinerBurned``, a fraction) is the whole share burned, whichever way. Most
    subnets burn by weighting the owner's hotkeys, and then it matches their
    weight (SN1: 42% and 42%). SN120 weights its owner not at all yet burns 10%,
    so UID 510, the only miner with weight, is paid 90% of the pool, not all of
    it. Whatever the owner's hotkeys don't account for is taken from the paid
    miners in proportion, and the larger of the two is the burn, so nothing is
    burned twice.

    Returns the miners and the pool: ``full_daily_alpha`` (all miner emission a
    day, as if nothing were burned) and ``burned`` (the fraction burned).
    """
    hotkeys, coldkeys = graph["hotkeys"], graph["coldkeys"]
    emission, consensus, incentive = graph["emission"], graph["consensus"], graph["incentives"]
    # The weight each miner is ranked and paid by: consensus, or incentive when
    # the subnet leaves consensus unset (otherwise it would show no miners at all).
    weight = consensus if sum(consensus) else incentive

    # Same set the chain burns for: the owner hotkey plus every hotkey the
    # owner coldkey has registered on the subnet.
    owner_hotkeys = {graph["owner_hotkey"]}
    owner_hotkeys.update(hk for hk, ck in zip(hotkeys, coldkeys) if ck == graph["owner_coldkey"])

    # The miners' pool: a day of what the chain sets aside for miners, measured where
    # it can be (see the docstring). Shared out by weight, this is each entitlement.
    if server_per_block is not None:
        pool_alpha = server_per_block / RAO_PER_UNIT * BLOCKS_PER_DAY
    else:
        pool_alpha = graph["alpha_out_emission"] / RAO_PER_UNIT * BLOCKS_PER_DAY * miner_share
    total_weight = sum(weight)
    # Burned: the owner's hotkeys' weight, or the chain's MinerBurned when that's more.
    # The difference comes out of the paid miners, scaled alike (``paid_factor``).
    owner_share = (
        sum(w for hk, w in zip(hotkeys, weight) if hk in owner_hotkeys) / total_weight if total_weight else 0.0
    )
    burned = max(owner_share, min(1.0, miner_burned)) if miner_burned is not None else owner_share
    paid_factor = (1 - burned) / (1 - owner_share) if owner_share < 1 else 0.0

    epochs_per_day = epochs_a_day(graph["tempo"])
    # A newly registered neuron can't be deregistered until its immunity period ends.
    immunity_ends = [reg + graph["immunity_period"] for reg in graph["block_at_registration"]]
    miners = []
    for uid, (hotkey, coldkey, em, w) in enumerate(zip(hotkeys, coldkeys, emission, weight)):
        if w == 0:  # not a ranked miner: a validator, or a slot earning nothing
            continue
        is_burned = hotkey in owner_hotkeys
        # Its part of the pool: by weight, less any burn on top for a paid miner.
        share = (w / total_weight if total_weight else 0.0) * (1.0 if is_burned else paid_factor)
        daily_alpha = share * pool_alpha
        recorded_alpha = em * epochs_per_day / RAO_PER_UNIT
        miners.append(
            {
                "uid": uid,
                "hotkey": hotkey,
                "coldkey": coldkey,
                "daily_alpha": daily_alpha,
                "daily_tao": daily_alpha * price,
                # What the chain last paid, for comparison: below the entitlement
                # when a subnet is emitting less than its full share.
                "recorded_daily_alpha": recorded_alpha,
                "recorded_daily_tao": recorded_alpha * price,
                "burned": is_burned,
                "consensus": w,  # the weight above: consensus, or incentive as fallback
                "share": share,  # of the miners' pool, as paid (a fraction)
                "immune_blocks_left": max(0, immunity_ends[uid] - graph["block"]),
                # Blocks since this hotkey registered. The chain keeps no record of
                # when a miner first earned, so this is registration age, nothing more.
                "age_blocks": max(0, graph["block"] - graph["block_at_registration"][uid]),
            }
        )
    miners.sort(key=lambda m: m["daily_alpha"], reverse=True)
    return miners, {"full_daily_alpha": pool_alpha if total_weight else 0.0, "burned": burned, "paid_factor": paid_factor}


def epochs_a_day(tempo: int) -> float:
    """Epochs per day: one every ``tempo`` blocks (measured: last_step steps by exactly tempo)."""
    return BLOCKS_PER_DAY / tempo if tempo else 0.0


async def add_balances(head, miners: list[dict]) -> None:
    """Fill in each miner's coldkey balance: free TAO plus all stake valued in TAO.

    Two batched reads for the handful of coldkeys on show, and the card can do
    without them, so a slow or failing read leaves the figures as None.
    """
    coldkeys = list(dict.fromkeys(miner["coldkey"] for miner in miners))  # a coldkey can hold several slots
    if not coldkeys:
        return
    balances, stakes = await asyncio.gather(
        optional(head.read("balances", coldkey_ss58s=coldkeys)),
        optional(head.read("stake_value_for_coldkeys", coldkey_ss58s=coldkeys)),
    )
    for miner in miners:
        balance = balances.get(miner["coldkey"]) if balances else None
        valuation = stakes.get(miner["coldkey"]) if stakes else None
        free = balance.tao if balance is not None else None
        staked = valuation.stake_value.tao if valuation is not None else None
        miner["free_tao"] = free
        miner["staked_tao"] = staked
        miner["balance_tao"] = free + staked if free is not None and staked is not None else None


async def build_price_history_all(client) -> dict[int, list[float]]:
    """Every subnet's alpha price over the last week, oldest sample first.

    One ``get_all_dynamic_info`` call returns the pool reserves of every subnet,
    so sampling it at a couple of dozen past blocks gives the whole dashboard's
    price history in one sweep — ~25 archive reads total, not per subnet. Price
    is tao_in / alpha_in, the same spot price a card shows. Dropped reads just
    thin the series; a subnet absent at an old block (not yet registered) simply
    starts later.
    """
    now = await client.block()
    span = PRICE_HISTORY_DAYS * BLOCKS_PER_DAY
    step = span // (PRICE_HISTORY_POINTS - 1)
    blocks = [now - span + i * step for i in range(PRICE_HISTORY_POINTS)]

    gate = asyncio.Semaphore(PRICE_HISTORY_CONCURRENCY)

    async def sweep(block: int):
        async with gate:
            for attempt in range(PRICE_HISTORY_RETRIES):
                try:
                    head = await client.at(block)
                    infos = await asyncio.wait_for(
                        head.runtime(SubnetInfoRuntimeApi.get_all_dynamic_info, []),
                        PRICE_HISTORY_READ_TIMEOUT)
                    return {info["netuid"]: info["tao_in"] / info["alpha_in"]
                            for info in infos if info and info.get("alpha_in")}
                except Exception:
                    await asyncio.sleep(0.3 * (attempt + 1))
            return None

    sweeps = [s for s in await asyncio.gather(*(sweep(b) for b in blocks)) if s]
    history: dict[int, list[float]] = {}
    for snapshot in sweeps:  # already oldest-first
        for netuid, price in snapshot.items():
            history.setdefault(netuid, []).append(price)
    return history


async def price_history_all(client) -> dict[int, list[float]]:
    return await cached(("price7d_all",), PRICE_HISTORY_TTL,
                        lambda: build_price_history_all(client))


async def price_history(client, netuid: int) -> list[float]:
    """One subnet's week of alpha price, from the shared all-subnet sweep."""
    return (await price_history_all(client)).get(netuid, [])


async def warm_price_history(client) -> None:
    """Keep the shared history fresh so a card never waits on the slow sweep."""
    while True:
        try:
            data = await build_price_history_all(client)
            _cache[("price7d_all",)] = (time.monotonic() + PRICE_HISTORY_TTL, data)
        except Exception:
            pass  # try again next interval; the endpoint still builds on demand
        await asyncio.sleep(PRICE_HISTORY_WARM_INTERVAL)


async def _query_at(client, block: int, item, netuid: int):
    """One subnet's value of a storage item as of a (past) block."""
    return await (await client.at(block)).query(item, [netuid])


# The registration fee's integer math, step for step as subtensor does it
# (subnets/registration.rs, utils/misc.rs): each block the fee is multiplied by a Q32
# decay factor and rounded down, each burned registration multiplies it by
# BurnIncreaseMult (U64F64 bits, at least 1.0) and rounds down, and either way it is
# then held to MinBurn and then to MaxBurn.
@functools.lru_cache(maxsize=None)
def burn_decay_q32(half_life: int) -> int:
    """The per-block decay factor in Q32 (1.0 == 1 << 32), found as the chain finds it:
    the largest factor whose half_life-th power, by repeated truncating Q32 multiplies,
    is still at most 1/2. The truncation lands it a hair above 2**(-1/half_life), one
    unit above the rounded value at some half-lives: at 240 blocks that drifted
    SN120's rebuilt day 165 rao off by evening."""
    if half_life <= 0:
        return 1 << 32  # no decay

    def mul(v, f):
        return min((v * f) >> 32, (1 << 64) - 1)

    def power(base, exp):
        result, factor = 1 << 32, base
        while exp:
            if exp & 1:
                result = mul(result, factor)
            exp >>= 1
            if exp:
                factor = mul(factor, factor)
        return result

    lo, hi = 0, 1 << 32
    while lo + 1 < hi:
        mid = lo + ((hi - lo) >> 1)
        if power(mid, half_life) > 1 << 31:
            hi = mid
        else:
            lo = mid
    return lo


def burn_decayed(x: int, half_life: int, lo: int, hi: int) -> int:
    """The fee after one block's decay."""
    return min(hi, max(lo, (x * burn_decay_q32(half_life)) >> 32))


def burn_bumped(x: int, mult_bits: int, lo: int, hi: int) -> int:
    """The fee after one burned registration."""
    return min(hi, max(lo, (x * max(mult_bits, 1 << 64)) >> 64))


async def build_burn_history(client, netuid: int) -> dict:
    """The registration fee (burn) over the last day, at every block — rebuilt, not sampled.

    The chain's burn is deterministic. Each block it decays by 2**(-1/BurnHalfLife)
    (a half-life of 360 blocks halves it every 360), rounded down; each registration
    multiplies it by BurnIncreaseMult (x1.26 on SN70, x1.05 on SN24); and it is held
    between MinBurn and MaxBurn. So the whole day follows from the burn at its start
    plus the blocks neurons registered in. That is the per-block series TaoMarketCap
    charts, and it matches theirs block for block.

    Registration blocks come from metagraph snapshots spaced a little under the
    immunity period: a fresh UID can't be replaced until its immunity ends, so every
    registration in the window shows up in at least one snapshot.

    The burn parameters can change during the day (SN7's half-life went from 360 to
    3,600 blocks one afternoon), so they're read at the window's start as well as now,
    and where they differ the change block is found by bisection and the day rebuilt
    piecewise. If the rebuilt end still misses the live burn (say an admin set the burn
    outright), the first block where the rebuild and the chain disagree is found the
    same way and the rebuild re-anchored there. "exact" says whether it then matches.

    A subnet registered during the day starts at its registration block instead.
    Before that its netuid didn't exist (or held an earlier, deregistered subnet), and
    the burn read there is a placeholder: 0.1 TAO that never decays. Registering the
    subnet then sets the burn outright (SN132: 1 TAO), not by a registration's
    multiplier. Rebuilding straight through put SN132's whole day 35x too low, and the
    safety net couldn't catch it: placeholder and rebuild disagree at every block, so
    each re-anchor moved one block. The window is still the day ("window_start_*"),
    the series just begins later ("start_*", "registered_block").
    """
    now = await client.block()
    day_start = now - BLOCKS_PER_DAY
    head = await client.at(now)
    hl, mult, min_burn, max_burn, burn_now, now_ms, graph, reg_allowed, recycled = await asyncio.gather(
        head.query(storage.SubtensorModule.BurnHalfLife, [netuid]),
        head.query(storage.SubtensorModule.BurnIncreaseMult, [netuid]),
        head.query(storage.SubtensorModule.MinBurn, [netuid]),
        head.query(storage.SubtensorModule.MaxBurn, [netuid]),
        head.query(storage.SubtensorModule.Burn, [netuid]),
        head.query(storage.Timestamp.Now),
        head.runtime(SubnetInfoRuntimeApi.get_metagraph, [netuid]),
        optional(head.query(storage.SubtensorModule.NetworkRegistrationAllowed, [netuid])),
        optional(head.query(storage.SubtensorModule.RAORecycledForRegistration, [netuid])),
    )
    if not isinstance(graph, dict):
        raise HTTPException(404, f"Subnet {netuid} does not exist")
    registered = int(graph["network_registered_at"])
    start = max(day_start, registered)  # the series' first block
    then = await client.at(start)

    gate = asyncio.Semaphore(PRICE_HISTORY_CONCURRENCY)

    async def archived(read):  # an archive read, retried: the public archive drops some
        async with gate:
            for attempt in range(PRICE_HISTORY_RETRIES):
                try:
                    return await asyncio.wait_for(read(), PRICE_HISTORY_READ_TIMEOUT)
                except Exception:
                    if attempt == PRICE_HISTORY_RETRIES - 1:
                        raise
                    await asyncio.sleep(2 * (attempt + 1))  # the archive rations historical reads

    immunity = int(graph["immunity_period"])
    step = max(BURN_SNAPSHOT_MIN_STEP, immunity - 100)
    snapshot_blocks = list(range(now - step, start, -step))

    async def metagraph_at(block):
        return await (await client.at(block)).runtime(SubnetInfoRuntimeApi.get_metagraph, [netuid])

    # The parameters behind the burn, as integers the rebuild works in.
    param_items = {
        "hl": storage.SubtensorModule.BurnHalfLife,
        "mult": storage.SubtensorModule.BurnIncreaseMult,  # U64F64: its raw bits
        "lo": storage.SubtensorModule.MinBurn,
        "hi": storage.SubtensorModule.MaxBurn,
    }
    as_int = lambda v: int(v["bits"] if isinstance(v, dict) else v)

    async def param_at(name, block):
        return as_int(await archived(lambda: _query_at(client, block, param_items[name], netuid)))

    async def time_at(block):
        return await (await client.at(block)).query(storage.Timestamp.Now)

    burn_start, start_ms, day_start_ms, *rest = await asyncio.gather(
        archived(lambda: then.query(storage.SubtensorModule.Burn, [netuid])),
        archived(lambda: then.query(storage.Timestamp.Now)),
        archived(lambda: time_at(day_start)) if start > day_start else nothing(),
        *(archived(lambda item=item: then.query(item, [netuid])) for item in param_items.values()),
        *(archived(lambda b=b: metagraph_at(b)) for b in snapshot_blocks),
    )
    params_start = dict(zip(param_items, map(as_int, rest[:len(param_items)])))
    older = rest[len(param_items):]

    registrations: Counter[int] = Counter()  # block -> neurons registered in it
    seen = set()
    for g in [graph, *older]:
        for uid, block in enumerate(g["block_at_registration"]):
            if start < block <= now and (uid, block) not in seen:
                seen.add((uid, block))
                registrations[block] += 1

    # Each parameter's timeline: (from block, value), a change found by bisecting
    # between two blocks whose values differ. A value set in block c is the state from
    # c on, but block c's own decay still used the old one (measured on SN7).
    params_now = {"hl": int(hl), "mult": as_int(mult), "lo": int(min_burn), "hi": int(max_burn)}

    async def changes(name, lo_b, lo_v, hi_b, hi_v):
        if lo_v == hi_v:
            return []
        if hi_b - lo_b == 1:
            return [(hi_b, hi_v)]
        mid = (lo_b + hi_b) // 2
        mid_v = await param_at(name, mid)
        return [*await changes(name, lo_b, lo_v, mid, mid_v), *await changes(name, mid, mid_v, hi_b, hi_v)]

    timeline = {name: [(start, params_start[name]),
                       *await changes(name, start, params_start[name], now, params_now[name])]
                for name in param_items}
    param_changes = [{"block": b, "param": name, "from": tl[i - 1][1], "to": v}
                     for name, tl in timeline.items() for i, (b, v) in enumerate(tl) if i]

    def at(name, block):  # the parameter's value as of the end of block
        value = timeline[name][0][1]
        for b, v in timeline[name]:
            if b > block:
                break
            value = v
        return value

    def rebuild(from_block, x):  # the burn from from_block (where it is x) to now, as the chain steps it
        out = [x]
        for block in range(from_block + 1, now + 1):
            p = block - 1  # this block's decay runs on the previous block's parameters
            x = burn_decayed(x, at("hl", p), at("lo", p), at("hi", p))
            for _ in range(registrations[block]):
                x = burn_bumped(x, at("mult", block), at("lo", block), at("hi", block))
            out.append(x)
        return out

    series = rebuild(start, int(burn_start))

    # Safety net: re-anchor at the first block the rebuild gets wrong, a few times over.
    async def burn_at(block):
        return int(await archived(lambda: _query_at(client, block, storage.SubtensorModule.Burn, netuid)))

    good = start  # the rebuild is known right up to here
    for _ in range(3):
        if abs(series[-1] - int(burn_now)) <= 2:
            break
        lo_b, hi_b = good, now
        while hi_b - lo_b > 1:
            mid = (lo_b + hi_b) // 2
            if abs(series[mid - start] - await burn_at(mid)) <= 2:
                lo_b = mid
            else:
                hi_b = mid
        series[hi_b - start:] = rebuild(hi_b, await burn_at(hi_b))
        good = hi_b

    return {
        "start_block": start,
        "end_block": now,
        "start_ms": int(start_ms),  # chain time of the first and last block, for clock labels
        "end_ms": int(now_ms),
        "burn": series,  # rao, one value per block from start_block to end_block
        # The day the graph spans; the series starts later if the subnet is younger.
        "window_start_block": day_start,
        "window_start_ms": int(day_start_ms if day_start_ms is not None else start_ms),
        "registered_block": registered if registered > day_start else None,
        "registrations": sorted(registrations),
        "half_life": params_now["hl"],
        "mult": params_now["mult"] / 2**64,
        "min_tao": params_now["lo"] / RAO_PER_UNIT,
        "max_tao": params_now["hi"] / RAO_PER_UNIT,
        "param_changes": param_changes,  # burn parameters changed during the day, if any
        "exact": abs(series[-1] - int(burn_now)) <= 2,  # a rao or two of rounding is fine
        # For the dialog's chips.
        "burn_now_tao": int(burn_now) / RAO_PER_UNIT,
        "registrations_24h": sum(registrations.values()),
        "immunity_period": immunity,
        "_params": params_now,  # (not sent) what the carry-forward needs
        "_counts": dict(registrations),
        "_registered": registered,
        "registration_allowed": None if reg_allowed is None else bool(reg_allowed),
        "total_recycled_tao": None if recycled is None else int(recycled) / RAO_PER_UNIT,
    }


def _public(d: dict) -> dict:
    return {k: v for k, v in d.items() if not k.startswith("_")}


async def burn_history(client, netuid: int) -> dict:
    """The day's burn, built at most every BURN_HISTORY_TTL and carried to the current block.

    The burn changes every block, so a cached day would trail the card's live fee by
    up to the cache's age. Rebuilding is deterministic, though: from the cached day's
    last value, the blocks since only need the live parameters and registrations
    (current state, no archive reads). If a parameter moved, the netuid now holds a
    different subnet, or the carried value misses the live burn, the day is rebuilt
    from scratch instead.
    """
    key = ("burn1d", netuid)
    base = await cached(key, BURN_HISTORY_TTL, lambda: build_burn_history(client, netuid))
    now = await client.block()
    gap = now - base["end_block"]
    if gap <= 0:
        return _public(base)
    head = await client.at(now)
    hl, mult, lo, hi, burn_now, now_ms, regs, allowed, recycled, registered = await asyncio.gather(
        head.query(storage.SubtensorModule.BurnHalfLife, [netuid]),
        head.query(storage.SubtensorModule.BurnIncreaseMult, [netuid]),
        head.query(storage.SubtensorModule.MinBurn, [netuid]),
        head.query(storage.SubtensorModule.MaxBurn, [netuid]),
        head.query(storage.SubtensorModule.Burn, [netuid]),
        head.query(storage.Timestamp.Now),
        head.query_map(storage.SubtensorModule.BlockAtRegistration, [netuid]),
        optional(head.query(storage.SubtensorModule.NetworkRegistrationAllowed, [netuid])),
        optional(head.query(storage.SubtensorModule.RAORecycledForRegistration, [netuid])),
        head.query(storage.SubtensorModule.NetworkRegisteredAt, [netuid]),
    )
    params = {"hl": int(hl), "mult": int(mult["bits"] if isinstance(mult, dict) else mult),
              "lo": int(lo), "hi": int(hi)}
    new = Counter(int(b) for _, b in regs if base["end_block"] < int(b) <= now)
    x, tail = base["burn"][-1], []
    same = params == base["_params"] and int(registered) == base["_registered"]
    if same and gap < base["immunity_period"]:  # a fresh UID is still in place
        for block in range(base["end_block"] + 1, now + 1):
            x = burn_decayed(x, params["hl"], params["lo"], params["hi"])
            for _ in range(new[block]):
                x = burn_bumped(x, params["mult"], params["lo"], params["hi"])
            tail.append(x)
    if not tail or abs(tail[-1] - int(burn_now)) > 2:  # couldn't carry it: build the day afresh
        _cache.pop(key, None)
        return _public(await cached(key, BURN_HISTORY_TTL, lambda: build_burn_history(client, netuid)))

    # The window moves on by the gap; the series loses only what falls out of it (none
    # while a young subnet's registration is still inside the day).
    window_start = base["window_start_block"] + gap
    start = max(window_start, base["_registered"])
    drop = start - base["start_block"]
    counts = {b: c for b, c in base["_counts"].items() if b > start} | dict(new)
    ms_per_block = ((base["end_ms"] - base["window_start_ms"])
                    / (base["end_block"] - base["window_start_block"]))
    return _public({
        **base,
        "start_block": start,
        "end_block": now,
        "start_ms": int(base["start_ms"] + drop * ms_per_block),
        "end_ms": int(now_ms),
        "burn": base["burn"][drop:] + tail,
        "window_start_block": window_start,
        "window_start_ms": int(base["window_start_ms"] + gap * ms_per_block),
        "registered_block": base["_registered"] if base["_registered"] > window_start else None,
        "registrations": sorted(counts),
        "registrations_24h": sum(counts.values()),
        "param_changes": [c for c in base["param_changes"] if c["block"] > start],
        "exact": True,
        "burn_now_tao": int(burn_now) / RAO_PER_UNIT,
        "registration_allowed": None if allowed is None else bool(allowed),
        "total_recycled_tao": None if recycled is None else int(recycled) / RAO_PER_UNIT,
    })


# Registrations per day for the reg-fee dialog. The chain keeps no registration log,
# only each UID's latest registration block (BlockAtRegistration). A fresh UID can't
# be replaced until its immunity period ends, so reading that map at snapshots spaced
# a little under the immunity period catches every registration. A month is dozens of
# historical reads, which the public archive rations, so a background task fetches the
# snapshots a couple at a time and keeps each on disk (a past block never changes);
# the endpoint answers at once from whatever has arrived and says how much is missing.
_reg_fill: dict[int, asyncio.Task] = {}


def _reg_cache_path(netuid: int, kind: str, block: int) -> Path:
    return REG_CACHE_DIR / str(netuid) / f"{kind}-{block}.json"


def _reg_cache_get(netuid: int, kind: str, block: int):
    try:
        return json.loads(_reg_cache_path(netuid, kind, block).read_text())
    except (OSError, ValueError):
        return None


def _reg_cache_put(netuid: int, kind: str, block: int, value) -> None:
    path = _reg_cache_path(netuid, kind, block)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value))
    tmp.replace(path)


_registered_pending: set[tuple[int, int]] = set()
_registered_retry_at = 0.0  # monotonic: when the archive may be asked again after refusing
_registered_turn = asyncio.Semaphore(1)  # one archive read at a time


def subnet_registered_ms(client, netuid: int, reg_block: int) -> int | None:
    """When the subnet's current registration happened (ms since 1970), from the
    chain's own clock at that block. Counting 12 s a block drifts: SN1 came out two
    weeks late, as early blocks ran slower. The read is an archive read, slow (~5 s)
    and rate-limited, so the card never waits for it: this returns what's on disk,
    or None (the card then estimates from the block count) while a background read,
    one at a time and backing off when refused, fetches it for the next refresh."""
    if reg_block <= 0:
        return None
    hit = _reg_cache_get(netuid, "subnet-registered", reg_block)
    if hit is not None:
        return hit
    key = (netuid, reg_block)
    if key not in _registered_pending and time.monotonic() >= _registered_retry_at:
        _registered_pending.add(key)
        asyncio.create_task(_fetch_registered_ms(client, netuid, reg_block))
    return None


async def _fetch_registered_ms(client, netuid: int, reg_block: int) -> None:
    global _registered_retry_at
    try:
        async with _registered_turn:
            if time.monotonic() < _registered_retry_at:
                return
            at = await asyncio.wait_for(client.at(reg_block), 30)
            ms = int(await asyncio.wait_for(at.query(storage.Timestamp.Now), 30))
            _reg_cache_put(netuid, "subnet-registered", reg_block, ms)
    except Exception:  # rate-limited or slow: leave the archive alone for a while
        _registered_retry_at = time.monotonic() + 300
    finally:
        _registered_pending.discard((netuid, reg_block))


def _reg_plan(now: int, immunity: int) -> tuple[int, list[int], list[int], bool]:
    """Window start, snapshot blocks (newest first) and timestamp anchors, on fixed grids."""
    span = (REG_HISTORY_DAYS + 1) * BLOCKS_PER_DAY  # a day extra, so the oldest date is whole
    start = now - span
    step = max(BURN_SNAPSHOT_MIN_STEP, immunity - 100, span // REG_SNAPSHOT_MAX)
    snaps = [b for b in range((now // step) * step, start, -step) if b < now]
    anchors = [b for b in range((now // REG_TIME_ANCHOR_STEP) * REG_TIME_ANCHOR_STEP,
                                start - REG_TIME_ANCHOR_STEP, -REG_TIME_ANCHOR_STEP) if b < now]
    complete = immunity >= span or step < immunity
    return start, snaps, anchors, complete


async def _reg_fill_task(client, netuid: int, snaps: list[int], anchors: list[int]) -> None:
    gate = asyncio.Semaphore(REG_FILL_CONCURRENCY)

    async def fetch(kind: str, block: int):
        if _reg_cache_get(netuid, kind, block) is not None:
            return
        async with gate:
            for attempt in range(4):
                try:
                    h = await client.at(block)
                    if kind == "regs":
                        rows = await h.query_map(storage.SubtensorModule.BlockAtRegistration, [netuid])
                        value = [[int(u), int(b)] for u, b in rows]
                    else:
                        value = int(await h.query(storage.Timestamp.Now))
                    _reg_cache_put(netuid, kind, block, value)
                    return
                except Exception:
                    await asyncio.sleep(5 * (attempt + 1))  # rate limits need a real pause

    try:  # anchors, then snapshots newest first, so recent days complete soonest
        await asyncio.gather(*(fetch("time", b) for b in anchors), *(fetch("regs", b) for b in snaps))
    finally:
        _reg_fill.pop(netuid, None)


async def registration_history(client, netuid: int) -> dict:
    now = await client.block()
    head = await client.at(now)
    graph, now_ms = await asyncio.gather(
        head.runtime(SubnetInfoRuntimeApi.get_metagraph, [netuid]),
        head.query(storage.Timestamp.Now))
    if not isinstance(graph, dict):
        raise HTTPException(404, f"Subnet {netuid} does not exist")
    now_ms, immunity = int(now_ms), int(graph["immunity_period"])
    registered = int(graph["network_registered_at"])
    start, snaps, anchors, complete = _reg_plan(now, immunity)
    # A subnet registered within the month (a new netuid, or a reused one) had no
    # registrations before that block. Older snapshots of its netuid hold nothing, or a
    # deregistered subnet's: SN57's bars showed the previous SN57's for 18 days. Skip
    # them, keeping one time anchor before it so its first day's date is interpolated.
    snaps = [b for b in snaps if b >= registered]
    anchors = [b for b in anchors if b + REG_TIME_ANCHOR_STEP > registered]

    loaded = {b: v for b in snaps if (v := _reg_cache_get(netuid, "regs", b)) is not None}
    times = {b: v for b in anchors if (v := _reg_cache_get(netuid, "time", b)) is not None}
    missing = len(snaps) - len(loaded) + len(anchors) - len(times)
    if missing and netuid not in _reg_fill:
        _reg_fill[netuid] = asyncio.create_task(_reg_fill_task(client, netuid, snaps, anchors))

    # Count only the stretch back from today that unbroken snapshots cover: each one
    # vouches for registrations up to an immunity period before it.
    floor = now - immunity
    for b in snaps:  # newest first
        if b not in loaded:
            break
        floor = b - immunity
    floor = max(floor, start, registered)  # (the registration's own block is the owner's UID 0)

    seen = {(u, b) for u, b in enumerate(int(x) for x in graph["block_at_registration"]) if floor < b <= now}
    for rows in loaded.values():
        seen.update((u, b) for u, b in rows if floor < b <= now)

    points = sorted([(now, now_ms), *times.items()])

    def time_of(block):  # straight lines between known chain times; 12 s/block beyond them
        for (b0, t0), (b1, t1) in zip(points, points[1:]):
            if b0 <= block <= b1:
                return t0 + (block - b0) * (t1 - t0) / (b1 - b0)
        b0, t0 = points[0]
        return t0 + (block - b0) * 12_000

    day = lambda ms: time.strftime("%Y-%m-%d", time.gmtime(ms / 1000))
    counts = Counter(day(time_of(b)) for _, b in seen)
    born = day(time_of(registered)) if registered > start else None
    if born and floor == registered:  # covered back to the registration: its first day is whole
        first_whole = born
    else:  # days before it aren't fully covered
        first_whole = day(time_of(floor) + 86_400_000) if floor > start else ""
    today = now_ms // 86_400_000
    days = [day((today - k) * 86_400_000) for k in range(REG_HISTORY_DAYS - 1, -1, -1)]
    return {
        # oldest first; today is partial; a day not yet covered (or before the subnet) is null, not 0
        "days": [{"date": d, "count": counts.get(d, 0) if d >= first_whole else None} for d in days],
        "total": sum(counts.get(d, 0) for d in days if d >= first_whole),
        "registered_date": born,  # the subnet's registration day, if within the month
        "complete": complete,  # False: immunity too short to catch every registration, counts are a floor
        "partial": missing > 0,  # still fetching snapshots in the background; ask again shortly
        "progress": [len(loaded) + len(times), len(snaps) + len(anchors)],
    }


async def subnet_summary(client, netuid: int) -> dict:
    block = await client.block()
    head = await client.at(block)
    graph = await head.runtime(SubnetInfoRuntimeApi.get_metagraph, [netuid])
    if not isinstance(graph, dict):
        raise HTTPException(404, f"Subnet {netuid} does not exist")

    # A subnet registered less than a day ago has nothing to compare against
    # (the chain returns placeholder values for a netuid that didn't exist yet).
    day_ago_block = block - BLOCKS_PER_DAY
    has_history = graph["network_registered_at"] <= day_ago_block
    day_ago = await client.at(day_ago_block)

    owner_coldkey = graph["owner_coldkey"]
    (
        price, fee, burned, burn_mode, network_immunity, owner_cut, min_burn, max_burn,
        pending_owner, pending_server, pending_validator, pending_root_divs,
        owner_balance, owner_stake, owner_stake_value, price_then,
    ) = await asyncio.gather(
        head.prices.alpha_price(netuid=netuid),
        head.subnets.burn(netuid),
        head.query(storage.SubtensorModule.MinerBurned, [netuid]),
        head.query(storage.SubtensorModule.RecycleOrBurn, [netuid]),
        head.query(storage.SubtensorModule.NetworkImmunityPeriod),
        head.query(storage.SubtensorModule.SubnetOwnerCut),  # default owner cut (18%), a fallback only
        # The registration burn adjusts with demand between these bounds.
        head.query(storage.SubtensorModule.MinBurn, [netuid]),
        head.query(storage.SubtensorModule.MaxBurn, [netuid]),
        # The pending-emission buckets that reveal this subnet's live owner/validator/miner split.
        head.query(storage.SubtensorModule.PendingOwnerCut, [netuid]),
        head.query(storage.SubtensorModule.PendingServerEmission, [netuid]),
        head.query(storage.SubtensorModule.PendingValidatorEmission, [netuid]),
        head.query(storage.SubtensorModule.PendingRootAlphaDivs, [netuid]),
        optional(head.read("balance", coldkey_ss58=owner_coldkey)),
        # The owner's stake on this subnet: total, and how much of it is locked.
        optional(head.read("stake_availability", coldkey_ss58=owner_coldkey, netuid=netuid)),
        # All of the owner's stake, on every subnet, valued in TAO at spot prices.
        optional(head.read("stake_value_for_coldkey", coldkey_ss58=owner_coldkey)),
        optional(day_ago.prices.alpha_price(netuid=netuid)) if has_history else nothing(),
    )

    def _burn_tao(v):
        if v is None:
            return None
        return v.tao if hasattr(v, "tao") else int(getattr(v, "rao", v)) / RAO_PER_UNIT

    price_tao = price["tao_per_alpha"]
    price_then_tao = price_then["tao_per_alpha"] if price_then else None
    burned_bits = burned.get("bits") if isinstance(burned, dict) else burned
    split = emission_split(
        pending_owner, pending_server, pending_validator, pending_root_divs, int(owner_cut) / 65535
    )
    blocks_since = int(graph["blocks_since_last_step"])
    miner_burned = burned_bits / FIXED_ONE if burned_bits is not None else None
    miners, pool = rank_miners(
        graph, price_tao, split["miner"],
        server_per_block=int(pending_server) / blocks_since if blocks_since > 0 else None,
        miner_burned=miner_burned,
    )
    paid = [m for m in miners if not m["burned"]]
    await add_balances(head, paid)
    identity = graph.get("identity") if isinstance(graph.get("identity"), dict) else {}
    locked_alpha = owner_stake["locked"].rao / RAO_PER_UNIT if owner_stake else None
    free_tao = owner_balance.tao if owner_balance is not None else None
    staked_tao = owner_stake_value.stake_value.tao if owner_stake_value is not None else None
    root_staked_tao = (
        sum(p.stake.rao for p in owner_stake_value.positions if p.netuid == 0) / RAO_PER_UNIT
        if owner_stake_value is not None
        else None
    )

    return {
        "netuid": netuid,
        "name": text(graph["name"]),
        "symbol": text(graph["symbol"]),
        # From the owner-set on-chain identity; None when missing or not a usable link.
        "logo_url": web_url(identity.get("logo_url")),
        # TaoMarketCap's saved copy, for when the owner's link is dead or missing.
        "logo_fallback_url": (await tmc_logos(wait=6)).get(netuid),
        "links": {
            "website": web_url(identity.get("subnet_url")),
            "github": web_url(identity.get("github_repo")),
        },
        "block": block,
        "tempo": graph["tempo"],
        # An epoch runs every `tempo` blocks, each subnet on its own phase (measured:
        # last_step steps by exactly tempo), so this is where the subnet is in it.
        "epoch": {
            "tempo": int(graph["tempo"]),
            "last_step": int(graph["last_step"]),
            "blocks_since": int(graph["blocks_since_last_step"]),
        },
        "epochs_per_day": epochs_a_day(graph["tempo"]),
        # 0 when the subnet gets no emission at all (then there is nothing to burn).
        "alpha_emission_per_block": graph["alpha_out_emission"] / RAO_PER_UNIT,
        # The subnet's age: its current registration (a reused netuid starts over).
        "registered": {
            "block": int(graph["network_registered_at"]),
            "age_blocks": max(0, block - int(graph["network_registered_at"])),
            # Exact, from the chain's clock; None until fetched (the card estimates).
            "ms": subnet_registered_ms(client, netuid, int(graph["network_registered_at"])),
        },
        # A new subnet can't be deregistered until its network immunity period ends.
        "immune_blocks_left": max(0, graph["network_registered_at"] + int(network_immunity) - block),
        "alpha_price": {
            "tao": price_tao,
            "tao_24h_ago": price_then_tao,
            "change_pct": pct_change(price_tao, price_then_tao),
        },
        "registration_fee": {
            "tao": fee.tao,
            # The registration burn moves with demand between these bounds.
            "min_tao": _burn_tao(min_burn),
            "max_tao": _burn_tao(max_burn),
        },
        # The subnet's AMM pool reserves: TAO in, alpha in (price = tao / alpha).
        "pool": {
            "tao": graph["tao_in"] / RAO_PER_UNIT,
            "alpha": graph["alpha_in"] / RAO_PER_UNIT,
        },
        "miner_burn": {
            # The share of miner emission burned, by owner hotkeys or on top (see rank_miners).
            "pct": pool["burned"] * 100,
            "chain_pct": miner_burned * 100 if miner_burned is not None else None,  # MinerBurned as stored
            # What a paid miner gets of its weight's worth: below 1 when the subnet burns
            # more than its owner hotkeys' weight (SN120: 0.9).
            "paid_factor": pool["paid_factor"],
            # Unset means the chain's default, which burns.
            "mode": "recycle" if burn_mode == "Recycle" else "burn",
            # All miner emission per day, as if nothing were burned.
            "full_daily_alpha": pool["full_daily_alpha"],
            "full_daily_tao": pool["full_daily_alpha"] * price_tao,
            "full_recorded_daily_tao": sum(m["recorded_daily_tao"] for m in miners),
            # The same whole for incentive: every miner's consensus, burned ones included.
            "full_consensus": sum(m["consensus"] for m in miners),
        },
        "owner": {
            "coldkey": owner_coldkey,
            # Total balance as Taostats shows it: free TAO plus all stake valued in TAO.
            "balance_tao": free_tao + staked_tao if free_tao is not None and staked_tao is not None else None,
            "free_tao": free_tao,
            "staked_tao": staked_tao,
            "root_staked_tao": root_staked_tao,
            "stake_alpha": owner_stake["total"].rao / RAO_PER_UNIT if owner_stake else None,
            "locked_alpha": locked_alpha,
            "locked_tao": locked_alpha * price_tao if locked_alpha is not None else None,
        },
        # Every active (non-burned) miner, highest-earning first; the card's table
        # scrolls, so the row count is just the number of active miners.
        "top_miners": paid,
        # Paid to miners only: incentive burned via owner hotkeys isn't counted.
        "miner_totals": {
            "count": len(paid),
            "daily_alpha": sum(m["daily_alpha"] for m in paid),
            "daily_tao": sum(m["daily_tao"] for m in paid),
            "consensus": sum(m["consensus"] for m in paid),
            "share": sum(m["share"] for m in paid),  # of the miners' pool, as paid
        },
        # This subnet's live emission split, as fractions: owner / validators / miners.
        "emission_split": split,
    }


async def subnet_list(client) -> list[dict]:
    """Every subnet with its spot price and share of TAO emission, and its rank by each."""
    head = await client.at()
    infos, prices = await asyncio.gather(
        head.runtime(SubnetInfoRuntimeApi.get_all_dynamic_info, []),
        head.prices.alpha_prices(),  # same spot price a card shows, for every subnet at once
    )
    live = [info for info in infos if info and info["netuid"] != 0]  # root has no alpha or miners
    # Every block the chain hands each subnet a slice of TAO; tao_in_emission is that
    # slice, so a subnet's share of the total is its emission percentage.
    network_emission = sum(info["tao_in_emission"] for info in live)
    subnets = [
        {
            "netuid": info["netuid"],
            "name": text(info["subnet_name"]),
            "symbol": text(info["token_symbol"]),
            "price_tao": prices.get(info["netuid"]),
            "price_rank": None,  # filled in below; stays None when the chain has no price
            "emission_pct": info["tao_in_emission"] / network_emission * 100 if network_emission else None,
            "emission_tao_per_day": info["tao_in_emission"] * BLOCKS_PER_DAY / RAO_PER_UNIT,
            "emission_rank": None,  # filled in below; None while the subnet gets no emission
        }
        for info in live
    ]
    priced = [s for s in subnets if s["price_tao"] is not None]
    for rank, subnet in enumerate(sorted(priced, key=lambda s: s["price_tao"], reverse=True), start=1):
        subnet["price_rank"] = rank
    emitting = [s for s in subnets if s["emission_pct"]]
    for rank, subnet in enumerate(sorted(emitting, key=lambda s: s["emission_pct"], reverse=True), start=1):
        subnet["emission_rank"] = rank
    return subnets


def chain_error(e: Exception) -> HTTPException:
    return HTTPException(502, f"Chain query failed: {type(e).__name__}: {e}")


def _get_json(url: str):
    req = urllib.request.Request(url, headers={"User-Agent": "subnet-viewer", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=8) as resp:
        return json.load(resp)


def _tao_price_coingecko() -> dict:
    d = _get_json("https://api.coingecko.com/api/v3/simple/price"
                  "?ids=bittensor&vs_currencies=usd&include_24hr_change=true")["bittensor"]
    return {"usd": float(d["usd"]), "change_24h_pct": d.get("usd_24h_change"), "source": "CoinGecko"}


def _tao_price_okx() -> dict:
    t = _get_json("https://www.okx.com/api/v5/market/ticker?instId=TAO-USDT")["data"][0]
    last, open_24h = float(t["last"]), float(t["open24h"])
    return {"usd": last, "change_24h_pct": (last / open_24h - 1) * 100 if open_24h else None, "source": "OKX"}


def _fetch_tmc_logos() -> dict[int, str]:
    """TaoMarketCap's own copy of every subnet's logo, by netuid.

    Owners' on-chain logo links rot: SN116 'Carbon' points at a file its site no
    longer has (404), yet TaoMarketCap still shows the logo, because it saves each
    one to its CDN. Every TaoMarketCap page embeds the full subnet list, image_url
    included, in its Next.js data, so one page read covers them all. Unofficial:
    if that ever changes this comes back empty and cards fall back to the symbol.
    The browser loads the image from TaoMarketCap's CDN; nothing is proxied here.
    """
    req = urllib.request.Request(
        TMC_LOGOS_PAGE, headers={"User-Agent": "Mozilla/5.0 (compatible; subnet-viewer)", "Accept": "text/html"}
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        html = resp.read(4_000_000).decode("utf-8", "replace")
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', html, re.S)
    if not m:
        return {}
    logos: dict[int, str] = {}

    def walk(o):
        if isinstance(o, dict):
            if isinstance(o.get("netuid"), int) and o.get("image_url"):
                url = web_url(o["image_url"])
                if url:
                    logos.setdefault(o["netuid"], url)
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    walk(json.loads(m.group(1)))
    return logos


_tmc_logos: dict[int, str] = {}
_tmc_logos_next = 0.0  # monotonic time of the next refresh
_tmc_logos_task: asyncio.Task | None = None


async def _refresh_tmc_logos() -> None:
    global _tmc_logos, _tmc_logos_next
    _tmc_logos_next = time.monotonic() + TMC_LOGOS_TTL
    try:
        logos = await asyncio.to_thread(_fetch_tmc_logos)
    except Exception:
        logos = {}
    if logos:
        _tmc_logos = logos
    else:  # unreachable or changed: keep what we had, try again in 10 minutes
        _tmc_logos_next = time.monotonic() + 600


async def tmc_logos(wait: float = 0.0) -> dict[int, str]:
    """The saved-logo map, refreshed in the background when stale. With nothing
    loaded yet (just started), waits up to ``wait`` seconds for the first read."""
    global _tmc_logos_task
    if time.monotonic() >= _tmc_logos_next and (_tmc_logos_task is None or _tmc_logos_task.done()):
        _tmc_logos_task = asyncio.create_task(_refresh_tmc_logos())
    if not _tmc_logos and wait and _tmc_logos_task and not _tmc_logos_task.done():
        with contextlib.suppress(Exception):
            await asyncio.wait_for(asyncio.shield(_tmc_logos_task), wait)
    return _tmc_logos


async def tao_price() -> dict:
    """TAO in US dollars with its 24h change. The chain has no USD price, so it comes
    from CoinGecko (averaged across exchanges), or OKX's TAO/USDT if CoinGecko fails."""
    for fetch in (_tao_price_coingecko, _tao_price_okx):
        try:
            return await asyncio.to_thread(fetch)
        except Exception:
            continue
    raise HTTPException(502, "TAO price unavailable")


@app.get("/api/tao-price")
async def get_tao_price():
    return await cached("tao_price", TAO_PRICE_TTL, tao_price)


@app.get("/api/subnets")
async def get_subnets():
    try:
        return await cached("subnets", SUBNET_LIST_TTL, lambda: subnet_list(app.state.client))
    except Exception as e:
        raise chain_error(e) from e


@app.get("/api/subnets/{netuid}")
async def get_subnet(netuid: int = PathParam(ge=1, le=65535)):
    try:
        return await cached(("subnet", netuid), SUMMARY_TTL, lambda: subnet_summary(app.state.client, netuid))
    except HTTPException:
        raise
    except Exception as e:
        raise chain_error(e) from e


@app.get("/api/subnets/{netuid}/price-7d")
async def get_price_history(netuid: int = PathParam(ge=1, le=65535)):
    """The week's alpha price for a card's sparkline. Slow to build, long cached."""
    try:
        history = await cached(("price7d", netuid), PRICE_HISTORY_TTL,
                               lambda: price_history(app.state.client, netuid))
        return {"netuid": netuid, "history_7d": history}
    except HTTPException:
        raise
    except Exception as e:
        raise chain_error(e) from e


@app.get("/api/subnets/{netuid}/registrations-30d")
async def get_registration_history(netuid: int = PathParam(ge=1, le=65535)):
    """Registrations per day over the last month, for the reg-fee dialog's bar chart."""
    try:
        data = await cached(("regs30d", netuid), REG_HISTORY_TTL,
                            lambda: registration_history(app.state.client, netuid))
        if data["partial"]:  # still filling: let the next poll see new snapshots
            _cache.pop(("regs30d", netuid), None)
        return {"netuid": netuid, **data}
    except HTTPException:
        raise
    except Exception as e:
        raise chain_error(e) from e


async def miner_slots(client, netuid: int) -> dict:
    """How full the subnet's UID slots are, live, for the reg-fee dialog: taken and
    maximum UIDs, how many hold a validator permit (the rest are miners), and how
    many registered within the immunity period, which a new registration can't
    replace. Once every slot is taken, a registration replaces the lowest-scoring
    UID that isn't immune."""
    block = await client.block()
    head = await client.at(block)
    graph = await head.runtime(SubnetInfoRuntimeApi.get_metagraph, [netuid])
    return {
        "used": int(graph["num_uids"]),
        "max": int(graph["max_uids"]),
        "validators": sum(1 for permit in graph["validator_permit"] if permit),
        "immune": sum(1 for reg in graph["block_at_registration"] if reg + graph["immunity_period"] > block),
    }


@app.get("/api/subnets/{netuid}/burn-1d")
async def get_burn_history(netuid: int = PathParam(ge=1, le=65535)):
    """The last day's registration fee (burn), in TAO, for the on-click graph, and how full the slots are."""
    try:
        history, slots = await asyncio.gather(burn_history(app.state.client, netuid), miner_slots(app.state.client, netuid))
        return {"netuid": netuid, **history, "slots": slots}
    except HTTPException:
        raise
    except Exception as e:
        raise chain_error(e) from e


# --- Seed Lab: an educational brute-force demo -------------------------------
#
# It generates REAL Bittensor wallets from random 12-word seed phrases, then asks
# the chain whether each one holds anything (free TAO or staked value). It never
# will: a 12-word seed has 2**128 possibilities, so stumbling onto a funded
# wallet is impossible in practice. The point is to let students watch the
# "funded wallets found" counter stay at zero forever.
#
# Seed phrases never leave this function: an address is derived and the phrase is
# dropped, so no response can hand anyone the keys to a wallet.

Keypair = sp_core.Keypair
# A chain round trip costs about the same whether it carries 50 addresses or 500,
# so a big batch is worth far more than a fast loop: it is the same two reads.
HUNT_BATCH = int(os.environ.get("SEED_LAB_BATCH", "1000"))
HUNT_PAUSE = 0.1  # a breather between batches, so one hunt can't swamp the node the cards share
# A node that stops answering must not leave a hunt hanging on a read forever.
HUNT_TIMEOUT = float(os.environ.get("SEED_LAB_TIMEOUT", "30"))  # a slower batch than this is abandoned
HUNT_MIN_BATCH = 50  # when the node pushes back, fall no lower than this
HUNT_BACKOFF = (2, 5, 15, 30, 60)  # seconds to wait after each successive failure
HUNT_REGROW_AFTER = 10  # clean batches before reaching for a bigger one again
# Making a wallet is CPU-bound and holds the GIL, so threads don't help — these do.
# One core is left for the server itself: taking it too raises the hunt's rate by
# about a third but makes the dashboard noticeably slower while a hunt runs.
GENERATOR_WORKERS = int(os.environ.get("SEED_LAB_WORKERS", "0")) or max(2, (os.cpu_count() or 2) - 1)
FEED_SAMPLES = 10  # recent wallets kept for the page's live feed (each takes two rows)
# A real, funded coldkey, checked by the same code as the random ones. It sits in
# the feed so the page always shows what a wallet with a balance looks like —
# otherwise every row reads empty and nothing proves the check works.
REFERENCE_COLDKEY = os.environ.get("SEED_LAB_REFERENCE", "5Hp26wDmuXRcX6cvUexHJXSdydp9covrXdepG7sygLxi5rjs")
REFERENCE_TTL = 30  # seconds; its balance barely moves and the page asks every second

# The dashboard is public; Seed Lab (page and API) needs a login. The password
# box is on the dashboard: a correct password sets a signed session cookie. With
# no password set, Seed Lab is switched off rather than left open.
SEED_LAB_PASSWORD = os.environ.get("SEED_LAB_PASSWORD", "")
SEED_LAB_DISABLED = "Seed Lab is turned off on this server (SEED_LAB_PASSWORD is not set)"
SESSION_COOKIE = "seed_lab_session"
SESSION_TTL = 12 * 3600
# Signs session cookies. It is new on every start, so a restart logs everyone out.
_session_key = secrets.token_bytes(32)


def _sign(expires: int) -> str:
    return hmac.new(_session_key, str(expires).encode(), hashlib.sha256).hexdigest()


def seed_lab_logged_in(request: Request) -> bool:
    expires, _, signature = request.cookies.get(SESSION_COOKIE, "").partition(".")
    return (
        bool(SEED_LAB_PASSWORD)
        and expires.isdigit()
        and int(expires) > time.time()
        and hmac.compare_digest(signature, _sign(int(expires)))
    )


def require_seed_lab_login(request: Request) -> None:
    if not SEED_LAB_PASSWORD:
        raise HTTPException(503, SEED_LAB_DISABLED)
    if not seed_lab_logged_in(request):
        raise HTTPException(401, "Log in to Seed Lab first")


class LoginRequest(BaseModel):
    password: str = Field(max_length=1024)


def random_wallet() -> tuple[str, str]:
    """A fresh wallet from a random seed: the phrase and the address it derives."""
    phrase = Keypair.generate_mnemonic()
    return phrase, Keypair.create_from_mnemonic(phrase).ss58_address


def _tao(value) -> float:
    return float(getattr(value, "tao", 0.0)) if value is not None else 0.0


def generate_wallets(count: int) -> list[tuple[str, str]]:
    """Runs in a worker process. Returns each phrase with its address."""
    return [random_wallet() for _ in range(count)]


async def make_wallets(count: int) -> list[tuple[str, str]]:
    """``count`` fresh wallets, generated across the worker processes at once."""
    pool = getattr(app.state, "generators", None)
    if pool is None:  # no pool (Seed Lab off, or it failed to start): do it here
        return await asyncio.to_thread(generate_wallets, count)
    share = max(1, count // GENERATOR_WORKERS)
    chunks = [share] * (count // share)
    if count % share:
        chunks.append(count % share)
    loop = asyncio.get_running_loop()
    batches = await asyncio.gather(*(loop.run_in_executor(pool, generate_wallets, n) for n in chunks))
    return [wallet for batch in batches for wallet in batch]


async def check_wallets(client, wallets: list[tuple[str | None, str]]) -> dict:
    """Ask the chain what each of these wallets holds.

    The phrase travels with an entry only while the wallet is empty, which is
    what every generated wallet is. A wallet holding a balance belongs to
    somebody, so its phrase is dropped here and never reaches a response.
    """
    addresses = [ss58 for _, ss58 in wallets]
    head = await client.at()
    balances, stakes = await asyncio.gather(
        head.read("balances", coldkey_ss58s=addresses),
        head.read("stake_value_for_coldkeys", coldkey_ss58s=addresses),
    )

    checked, hits = [], []
    for phrase, ss58 in wallets:
        free = _tao(balances.get(ss58))
        staked = _tao(getattr(stakes.get(ss58), "stake_value", None))
        entry = {"ss58": ss58, "free_tao": free, "staked_tao": staked}
        if free > 0 or staked > 0:
            hits.append(entry)  # no phrase, here or anywhere downstream
        elif phrase:
            entry["phrase"] = phrase
        checked.append(entry)

    return {
        "tried": len(addresses),
        "block": head.block,
        "samples": checked[:FEED_SAMPLES],  # the live feed shows this many
        "hits": hits,            # funded wallets: always empty in practice
    }


CLOCK_TICKS = os.sysconf("SC_CLK_TCK")
PAGE_SIZE = os.sysconf("SC_PAGE_SIZE")


class Usage:
    """What the app and the machine are using, read from /proc — no extra packages.

    A CPU percentage needs two readings, so each call measures the stretch since
    the previous one. The page asks once a second, which makes that the window.
    """

    def __init__(self):
        self._last: tuple[float, float, list[tuple[int, int]]] | None = None
        self._last_net: tuple[float, int, int] | None = None

    @staticmethod
    def _process_cpu_seconds() -> float:
        # Fields after the ")" that closes the process name: utime and stime.
        fields = Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / CLOCK_TICKS

    @staticmethod
    def _cpu_jiffies() -> list[tuple[int, int]]:
        """(busy + idle, idle) for the whole machine first, then for each core."""
        rows = []
        for line in Path("/proc/stat").read_text().splitlines():
            if not line.startswith("cpu"):
                break
            values = [int(v) for v in line.split()[1:]]
            rows.append((sum(values), values[3] + values[4]))  # everything, and idle + iowait
        return rows

    @staticmethod
    def _network_bytes() -> tuple[int, int]:
        """Bytes in and out across every real interface; loopback doesn't count."""
        received = sent = 0
        for line in Path("/proc/net/dev").read_text().splitlines()[2:]:
            name, _, counters = line.partition(":")
            if name.strip() == "lo":
                continue
            fields = counters.split()
            received, sent = received + int(fields[0]), sent + int(fields[8])
        return received, sent

    @staticmethod
    def _busy_pct(now: tuple[int, int], before: tuple[int, int]) -> float | None:
        ticks = now[0] - before[0]
        return max(0.0, (ticks - (now[1] - before[1])) / ticks * 100) if ticks > 0 else None

    def read(self) -> dict:
        now = time.monotonic()
        process_cpu, cpus = self._process_cpu_seconds(), self._cpu_jiffies()
        process_pct, machine_pct, core_pct = None, None, []
        if self._last and len(self._last[2]) == len(cpus):
            seconds = now - self._last[0]
            if seconds > 0:
                process_pct = max(0.0, (process_cpu - self._last[1]) / seconds * 100)
            machine_pct = self._busy_pct(cpus[0], self._last[2][0])
            core_pct = [self._busy_pct(core, was) for core, was in zip(cpus[1:], self._last[2][1:])]
        self._last = (now, process_cpu, cpus)

        received, sent = self._network_bytes()
        down_bps = up_bps = None
        if self._last_net:
            seconds = now - self._last_net[0]
            if seconds > 0:
                down_bps = max(0.0, (received - self._last_net[1]) / seconds)
                up_bps = max(0.0, (sent - self._last_net[2]) / seconds)
        self._last_net = (now, received, sent)

        memory = {}
        for line in Path("/proc/meminfo").read_text().splitlines():
            name, _, rest = line.partition(":")
            memory[name] = int(rest.split()[0]) * 1024  # kB on every line
        total = memory.get("MemTotal", 0)
        return {
            "cpu_pct": process_pct,  # the app's share of one core, as top counts it
            "machine_cpu_pct": machine_pct,  # the whole machine, across every core
            "core_pct": core_pct,  # each core on its own
            "cores": os.cpu_count(),
            "rss_bytes": int(Path("/proc/self/statm").read_text().split()[1]) * PAGE_SIZE,
            "machine_mem_used_bytes": total - memory.get("MemAvailable", 0),
            "machine_mem_total_bytes": total,
            "net_down_bps": down_bps,  # bytes a second over every real interface
            "net_up_bps": up_bps,
        }


usage = Usage()


class Hunt:
    """One hunt, running here rather than in a browser tab.

    The page only starts, stops and reads it, so reloading, closing or opening a
    second tab changes nothing: the count carries on. Nobody needs to be watching
    either — a hunt runs until Stop is pressed or the server goes down.
    """

    def __init__(self):
        self.task: asyncio.Task | None = None
        self.started_at: float | None = None  # set while a stretch is running
        self.elapsed = 0.0  # seconds spent hunting, banked when a stretch ends
        self.tried = 0
        self.hits: list[dict] = []
        self.samples: list[dict] = []
        self.error: str | None = None
        self.batch = HUNT_BATCH  # shrinks when the chain pushes back, grows back when it stops
        self.failures = 0  # consecutive failed batches
        self.clean = 0  # consecutive good ones, counted while the batch is below full size
        self.retry_at: float | None = None  # set while waiting out a failure

    @property
    def running(self) -> bool:
        return self.task is not None and not self.task.done()

    def seconds(self) -> float:
        return self.elapsed + (time.monotonic() - self.started_at if self.started_at else 0.0)

    def status(self) -> dict:
        return {
            "running": self.running,
            "tried": self.tried,
            "elapsed": self.seconds(),
            "samples": self.samples,
            "hits": self.hits,
            "error": self.error,
            "batch": self.batch,
            "failures": self.failures,
            "retry_in": max(0.0, self.retry_at - time.monotonic()) if self.retry_at else 0.0,
            "usage": usage.read(),  # hunting is the heaviest thing this app does
        }

    def start(self, client) -> dict:
        if not self.running:
            self.error = None
            self.started_at = time.monotonic()
            self.task = asyncio.create_task(self._run(client))
        return self.status()

    async def stop(self) -> dict:
        task, self.task = self.task, None
        if task and not task.done():
            task.cancel()  # _run banks the elapsed time on its way out
            # Bounded: a read wedged inside the SDK must not hold up the answer.
            with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                await asyncio.wait_for(asyncio.shield(task), 5)
        return self.status()

    async def reset(self) -> dict:
        await self.stop()
        self.elapsed, self.tried, self.hits, self.samples, self.error = 0.0, 0, [], [], None
        self.batch, self.failures, self.clean, self.retry_at = HUNT_BATCH, 0, 0, None
        return self.status()

    def _record(self, batch: dict) -> None:
        self.tried += batch["tried"]
        self.samples = (batch["samples"][::-1] + self.samples)[:FEED_SAMPLES]
        self.hits.extend(batch["hits"])
        self.failures, self.error, self.retry_at = 0, None, None
        self.clean += 1
        if self.batch < HUNT_BATCH and self.clean >= HUNT_REGROW_AFTER:
            self.batch = min(HUNT_BATCH, self.batch * 2)  # the node is coping again; ask for more
            self.clean = 0

    async def _stumble(self, failure: Exception) -> None:
        """A batch failed. Ask for less, wait a while, and keep the hunt alive."""
        self.failures += 1
        self.clean = 0
        self.batch = max(HUNT_MIN_BATCH, self.batch // 2)
        wait = HUNT_BACKOFF[min(self.failures, len(HUNT_BACKOFF)) - 1]
        reason = "took too long" if isinstance(failure, TimeoutError) else f"{type(failure).__name__}: {failure}"
        self.error = f"Chain read {reason} ({self.failures} in a row); batches of {self.batch} now"
        self.retry_at = time.monotonic() + wait
        try:
            await asyncio.sleep(wait)
        finally:
            self.retry_at = None

    async def _run(self, client) -> None:
        # The next batch of wallets is made while the current one is being
        # checked, so neither the cores nor the chain connection sits idle.
        upcoming = asyncio.create_task(make_wallets(self.batch))
        try:
            while True:
                wallets = await upcoming
                upcoming = asyncio.create_task(make_wallets(self.batch))
                try:
                    # A read that hangs would leave the hunt "running" and going
                    # nowhere, so it is given a deadline rather than forever.
                    batch = await asyncio.wait_for(check_wallets(client, wallets), HUNT_TIMEOUT)
                except asyncio.CancelledError:
                    raise
                except Exception as failure:
                    await self._stumble(failure)  # a rate limit is a wait, not the end of the hunt
                    continue
                self._record(batch)
                await asyncio.sleep(HUNT_PAUSE)
        except asyncio.CancelledError:
            raise
        finally:
            upcoming.cancel()
            if self.started_at is not None:
                self.elapsed += time.monotonic() - self.started_at
                self.started_at = None


hunt = Hunt()


async def reference_wallet() -> dict | None:
    """The known coldkey's balance, read exactly as a random wallet's would be."""
    if not REFERENCE_COLDKEY:
        return None

    async def read():
        try:
            checked = await check_wallets(app.state.client, [(None, REFERENCE_COLDKEY)])
            return checked["samples"][0] if checked["samples"] else None
        except Exception:
            return None  # the feed can do without it; the hunt carries on

    return await cached("seed-lab-reference", REFERENCE_TTL, read)


async def with_reference(status: dict) -> dict:
    return {**status, "reference": await reference_wallet()}


@app.get("/api/seed-lab/hunt", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_hunt_status():
    return await with_reference(hunt.status())


@app.post("/api/seed-lab/hunt/start", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_hunt_start():
    return await with_reference(hunt.start(app.state.client))


@app.post("/api/seed-lab/hunt/stop", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_hunt_stop():
    return await with_reference(await hunt.stop())


@app.post("/api/seed-lab/hunt/reset", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_hunt_reset():
    return await with_reference(await hunt.reset())


# --- Golden coldkeys: wallets whose address ends in a chosen word ----------------
#
# Unlike the hunt, this KEEPS the seed phrase of what it finds: the point is a new
# wallet for the user to own (a "vanity" address), not a look at anyone else's.
# Workers return only the matches, so no other phrase leaves a worker process.
# A match's phrase is written to a root-only file outside the repo and handed out
# only to a logged-in Seed Lab user who asks for that one address, never in status.
#
# Addresses are Base58, which has no 0, O, I or lowercase l, so "gold" can only
# ever appear as "goLd": endings match without regard to case.
GOLDEN_FILE = Path(os.environ.get("GOLDEN_FILE", Path.home() / ".subnet-viewer" / "golden-coldkeys.json"))
GOLDEN_BATCH = 300  # wallets per worker per round (~1 s at ~250 wallets/s a core)
GOLDEN_MAX_LEN = 8  # past ~6 characters a find takes months anyway
GOLDEN_MAX_WORDS = 10
GOLDEN_DEFAULT_WORDS = ["gold", "luck", "love"]
BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def _cases(ch: str) -> int:
    """How many of ch's cases Base58 has: 2 for g (g, G), 1 for l (only L), 0 for 0."""
    return len({ch.lower(), ch.upper()} & set(BASE58))


def golden_word_problem(word: str) -> str | None:
    if not 1 <= len(word) <= GOLDEN_MAX_LEN:
        return f"“{word}”: use 1 to {GOLDEN_MAX_LEN} characters"
    impossible = sorted({c for c in word if _cases(c) == 0})
    if impossible:
        return f"“{word}”: an address can't contain {' '.join(impossible)}"
    return None


def golden_odds(word: str) -> float:
    """Chance a random address ends in word (either case): Base58 digits are uniform."""
    odds = 1.0
    for c in word:
        odds *= _cases(c) / 58
    return odds


def find_golden(count: int, words: list[str]) -> list[tuple[str, str, str]]:
    """Runs in a worker process. Of ``count`` fresh wallets, the (phrase, address,
    word) of those whose address ends in one of ``words`` (lowercase), ignoring case."""
    found = []
    for _ in range(count):
        phrase, ss58 = random_wallet()
        tail = ss58[-GOLDEN_MAX_LEN:].lower()
        for word in words:
            if tail.endswith(word):
                found.append((phrase, ss58, word))
                break
    return found


class Golden:
    """The golden-coldkey search: like the hunt, it runs here, not in the tab."""

    def __init__(self):
        self.task: asyncio.Task | None = None
        self.started_at: float | None = None
        self.elapsed = 0.0
        self.tried = 0
        self.error: str | None = None
        saved = self._load()
        self.words: list[str] = saved.get("words", GOLDEN_DEFAULT_WORDS)
        self.found: list[dict] = saved.get("found", [])

    @property
    def running(self) -> bool:
        return self.task is not None and not self.task.done()

    def seconds(self) -> float:
        return self.elapsed + (time.monotonic() - self.started_at if self.started_at else 0.0)

    @staticmethod
    def _load() -> dict:
        try:
            return json.loads(GOLDEN_FILE.read_text())
        except (OSError, ValueError):
            return {}

    def _save(self) -> None:
        # Root-only, written whole and swapped in, so a crash never leaves half a file.
        GOLDEN_FILE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        tmp = GOLDEN_FILE.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump({"words": self.words, "found": self.found}, f)
        os.replace(tmp, GOLDEN_FILE)

    def status(self) -> dict:
        seconds = self.seconds()
        rate = self.tried / seconds if seconds > 1 else 0.0
        odds = sum(golden_odds(w) for w in self.words)
        return {
            "running": self.running,
            "words": [{"word": w, "odds": golden_odds(w)} for w in self.words],
            "tried": self.tried,
            "elapsed": seconds,
            "rate": rate,
            "expected_seconds": 1 / (odds * rate) if odds and rate else None,  # per find, any word
            "found": [{k: f[k] for k in ("address", "word", "found_at")} for f in self.found],  # no phrases
            "error": self.error,
            "hunt_running": hunt.running,  # the two share the worker processes
        }

    def set_words(self, words: list[str]) -> dict:
        clean = list(dict.fromkeys(w.strip().lower() for w in words if w.strip()))
        if len(clean) > GOLDEN_MAX_WORDS:
            raise HTTPException(400, f"Up to {GOLDEN_MAX_WORDS} endings")
        for word in clean:
            if problem := golden_word_problem(word):
                raise HTTPException(400, problem)
        self.words = clean  # a running search picks these up from its next round
        self._save()
        return self.status()

    def start(self) -> dict:
        if not self.words:
            raise HTTPException(400, "Add an ending to look for first")
        if not self.running:
            self.error = None
            self.started_at = time.monotonic()
            self.task = asyncio.create_task(self._run())
        return self.status()

    async def stop(self) -> dict:
        task, self.task = self.task, None
        if task and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                await asyncio.wait_for(asyncio.shield(task), 5)
        return self.status()

    def _entry(self, address: str) -> dict:
        for f in self.found:
            if f["address"] == address:
                return f
        raise HTTPException(404, "No such golden coldkey")

    def reveal(self, address: str) -> str:
        return self._entry(address)["mnemonic"]

    def delete(self, address: str) -> dict:
        self.found.remove(self._entry(address))
        self._save()
        return self.status()

    def clear(self, addresses: list[str]) -> dict:
        """Delete these finds, seed phrases and all, in one go. The page names each one,
        so a find that arrives while the owner is confirming isn't swept away too."""
        gone = set(addresses)
        self.found = [f for f in self.found if f["address"] not in gone]
        self._save()
        return self.status()

    async def _run(self) -> None:
        pool = getattr(app.state, "generators", None)
        loop = asyncio.get_running_loop()
        try:
            while True:
                words = list(self.words)  # read each round, so edits apply while running
                if not words:
                    await asyncio.sleep(1)
                    continue
                if pool is None:
                    batches = [await asyncio.to_thread(find_golden, GOLDEN_BATCH, words)]
                else:
                    batches = await asyncio.gather(
                        *(loop.run_in_executor(pool, find_golden, GOLDEN_BATCH, words) for _ in range(GENERATOR_WORKERS)))
                self.tried += GOLDEN_BATCH * len(batches)
                known = {f["address"] for f in self.found}
                new = [{"address": ss58, "word": word, "mnemonic": phrase, "found_at": time.time()}
                       for batch in batches for phrase, ss58, word in batch if ss58 not in known]
                if new:
                    self.found.extend(new)
                    self._save()
        except asyncio.CancelledError:
            raise
        except Exception as failure:
            self.error = f"The search stopped: {type(failure).__name__}: {failure}"
        finally:
            if self.started_at is not None:
                self.elapsed += time.monotonic() - self.started_at
                self.started_at = None


golden = Golden()


class GoldenWords(BaseModel):
    words: list[str] = Field(max_length=GOLDEN_MAX_WORDS)


class GoldenAddress(BaseModel):
    address: str = Field(max_length=64)


class GoldenAddresses(BaseModel):
    addresses: list[str] = Field(max_length=100_000)


@app.get("/api/seed-lab/golden", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_golden():
    return golden.status()


@app.put("/api/seed-lab/golden/words", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_golden_words(req: GoldenWords):
    return golden.set_words(req.words)


@app.post("/api/seed-lab/golden/start", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_golden_start():
    return golden.start()


@app.post("/api/seed-lab/golden/stop", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_golden_stop():
    return await golden.stop()


@app.post("/api/seed-lab/golden/reveal", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_golden_reveal(req: GoldenAddress, response: Response):
    response.headers["Cache-Control"] = "no-store"  # a seed phrase is never kept by a cache
    return {"address": req.address, "mnemonic": golden.reveal(req.address)}


@app.post("/api/seed-lab/golden/delete", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_golden_delete(req: GoldenAddress):
    return golden.delete(req.address)


@app.post("/api/seed-lab/golden/clear", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_golden_clear(req: GoldenAddresses):
    return golden.clear(req.addresses)


@app.get("/api/seed-lab/session")
async def seed_lab_session(request: Request):
    return {"enabled": bool(SEED_LAB_PASSWORD), "logged_in": seed_lab_logged_in(request)}


@app.post("/api/seed-lab/login", status_code=204)
async def seed_lab_login(req: LoginRequest, request: Request, response: Response):
    if not SEED_LAB_PASSWORD:
        raise HTTPException(503, SEED_LAB_DISABLED)
    if not secrets.compare_digest(req.password.encode(), SEED_LAB_PASSWORD.encode()):
        raise HTTPException(401, "Wrong password")
    expires = int(time.time()) + SESSION_TTL
    response.set_cookie(
        SESSION_COOKIE,
        f"{expires}.{_sign(expires)}",
        max_age=SESSION_TTL,
        httponly=True,
        samesite="lax",
        secure=request.url.scheme == "https",
    )


@app.get("/api/seed-lab/visitors", dependencies=[Depends(require_seed_lab_login)])
async def seed_lab_visitors(request: Request, response: Response):
    """The addresses using the dashboard, most recently seen first (see Visitors)."""
    response.headers["Cache-Control"] = "no-store"
    return {
        "you": request.client.host if request.client else None,
        # This server's own public address: a browser on its desktop comes in through it.
        "server": urlsplit(PUBLIC_URL).hostname if PUBLIC_URL else None,
        "now": time.time(),
        "online_seconds": VISITOR_ONLINE_SECONDS,
        "visitors": [{**v, "net": ip_labels.get(v["ip"])} for v in visitors.listing()],
        # Lookups still to do, and why they're paused if they are.
        "labels_pending": sum(1 for v in visitors.listing() if ip_labels.get(v["ip"]) is None),
        "labels_note": ip_labels.note,
    }


@app.post("/api/seed-lab/logout", status_code=204)
async def seed_lab_logout(response: Response):
    response.delete_cookie(SESSION_COOKIE)


@app.get("/seed-lab", include_in_schema=False)
async def seed_lab_page(request: Request):
    if not seed_lab_logged_in(request):
        # The password box lives on the dashboard; send the visitor there with it open.
        return RedirectResponse("/?login=seed-lab", status_code=303)
    # no-store: otherwise browsers may reshow a cached copy without asking the server, skipping the login.
    return FileResponse(STATIC_DIR / "seed-lab.html", headers={"Cache-Control": "no-store"})


@app.get("/logo.jpg", include_in_schema=False)
async def logo():
    # Served by name: there is no static mount, which is what keeps seed-lab.html behind the login.
    return FileResponse(STATIC_DIR / "logo.jpg")


@app.get("/", include_in_schema=False)
async def index():
    # no-cache: the browser may keep a copy but has to ask whether it is still
    # current, so an updated dashboard shows up on the next load, not hours later.
    return FileResponse(STATIC_DIR / "index.html", headers={"Cache-Control": "no-cache"})


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host=os.environ.get("HOST", "127.0.0.1"), port=int(os.environ.get("PORT", "8000")))
