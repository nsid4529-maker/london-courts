#!/usr/bin/env python3
"""Writes one small file with the free courts and pitches in London, from the operators' open data feeds.

    python3 build.py OUT_FOLDER

OUT_FOLDER keeps two files between runs:
  slots.json     what apps read: free slots in the next 30 days, and how far each feed has been read
  state.json.gz  everything still needed for the next run, including slots further ahead

The first run reads every feed in full, which takes a few minutes. Later runs read only what changed since.
An app loads slots.json, then follows each feed from the position given there, so its times are live even when
this job is late.
"""
import calendar, gzip, json, os, re, sys, time, urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
DAY = 86_400
DAYS_AHEAD = 30
# Feeds forget deleted slots after seven days, so an older position can't be continued.
OLDEST_POSITION = 5 * DAY
BOOKTEQ_KEEPS = 90 * DAY
MICRO = 1_000_000
TIME_LIMIT = 20 * 60
started = time.time()


# --- Reading feeds -----------------------------------------------------------------------------------------------

def fetch(url):
    """One page of a feed, trying again when the operator is busy."""
    for attempt in range(4):
        if time.time() - started > TIME_LIMIT:
            raise TimeoutError("out of time")
        try:
            request = urllib.request.Request(url, headers={"Accept-Encoding": "gzip", "User-Agent": "openactive-reader"})
            with urllib.request.urlopen(request, timeout=60) as response:
                body = response.read()
                if response.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
            return json.loads(body)
        except urllib.error.HTTPError as error:
            if attempt == 3 or error.code not in (429, 500, 502, 503, 504):
                raise
            wait = error.headers.get("Retry-After") or ""
            time.sleep(min(int(wait) if wait.isdigit() else 5 * 2 ** attempt, 60))
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            if attempt == 3:
                raise
            time.sleep(5 * 2 ** attempt)


def is_bookteq(url):
    return urllib.parse.urlsplit(url).hostname.endswith(".bookteq.com")


def position(modified, url):
    """The address that reads on from a counter value, including that value."""
    return urllib.parse.urlsplit(url)._replace(query=f"afterTimestamp={modified - 1}&afterId=0").geturl()


def seconds(text):
    """PT55M, P14D and P1DT2H as seconds. None for anything else."""
    match = re.fullmatch(r"P(?:(\d+)W)?(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?", text or "")
    if not match or not any(match.groups()):
        return None
    return sum(int(n or 0) * size for n, size in zip(match.groups(), (7 * DAY, DAY, 3600, 60, 1)))


def moment(text):
    """An ISO 8601 time with an offset, as seconds since 1970."""
    match = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.\d+)?(Z|[+-]\d\d:?\d\d)", text or "")
    if not match:
        return None
    offset = match[2].replace(":", "")
    shift = 0 if offset == "Z" else int(offset[0] + "1") * (int(offset[1:3]) * 3600 + int(offset[3:]) * 60)
    return calendar.timegm(time.strptime(match[1], "%Y-%m-%dT%H:%M:%S")) - shift


def free_slot(data, modified):
    """[facility, start, end, places left, lowest price, opens, closes, counter], or None when it isn't free."""
    facility = data.get("facilityUse")
    facility = facility.get("@id") if isinstance(facility, dict) else facility
    start, left = moment(data.get("startDate")), data.get("remainingUses")
    end = moment(data.get("endDate"))
    if end is None and start is not None and seconds(data.get("duration")):
        end = start + seconds(data["duration"])
    if start is None or end is None or end <= start or not isinstance(left, int) or left < 1:
        return None
    offers = data.get("offers") or []
    if offers and all(str(o.get("openBookingInAdvance", "")).endswith("Unavailable") for o in offers):
        return None
    # £0 often means "see our site", so it counts as no price.
    prices = [o["price"] for o in offers if isinstance(o.get("price"), (int, float)) and o["price"] > 0]
    opens = [seconds(o.get("validFromBeforeStartDate")) for o in offers]
    closes = [seconds(o.get("validThroughBeforeStartDate")) for o in offers]
    return [facility, start, end, left, min(prices, default=None),
            start - max(opens) if opens and None not in opens else None,
            start - min(closes) if closes and None not in closes else None, modified]


def facility_of(data):
    facility = data.get("facilityUse")
    return facility.get("@id") if isinstance(facility, dict) else facility


def read_section(url, begin, end, wanted):
    """Follows a feed from `url` until counter `end`, or to its newest change. Returns changes and the next address."""
    changes, at, step = {}, begin, MICRO
    host = urllib.parse.urlsplit(url).hostname
    while True:
        page = fetch(url)
        for item in page["items"]:
            modified, data = int(item["modified"]), item.get("data")
            if modified < changes.get(item["id"], (0,))[0]:
                continue
            if item["state"] == "deleted" or not data:
                changes[item["id"]] = (modified, None)
            elif facility_of(data) in wanted:
                changes[item["id"]] = (modified, free_slot(data, modified))
        if page["items"]:
            at, step = int(page["items"][-1]["modified"]), MICRO
            following = page["next"]
            if urllib.parse.urlsplit(following).hostname != host:
                raise ValueError("the feed points to another site")
            if (end and at >= end) or following == url:
                return changes, following
            url = following
            continue
        # Bookteq leaves past slots out of a page after picking what goes in it, so an empty page can have more after it.
        recent = int((time.time() - 3600) * MICRO)
        if not is_bookteq(url) or at >= recent - 3600 * MICRO:
            return changes, page["next"]
        at, step = min(at + step, recent), step * 2
        if end and at >= end:
            return changes, url
        url = position(at, url)


def sections(url, parts):
    """Splits a whole feed into parts to read side by side: (address, first counter, last counter)."""
    if is_bookteq(url):
        # Without a position it starts with last week's changes.
        low, high = int((time.time() - BOOKTEQ_KEEPS) * MICRO), int(time.time() * MICRO)
    else:
        items = fetch(url)["items"]
        if not items:
            return [(url, 0, None)]
        low, step = int(items[0]["modified"]), 1 << 20
        while step < 1 << 40 and fetch(position(low + step, url))["items"]:
            step *= 2
        high, outside = low + step // 2, low + step
        for _ in range(4):
            middle = (high + outside) // 2
            if fetch(position(middle, url))["items"]:
                high = middle
            else:
                outside = middle
    bounds = [low + (high - low) * n // parts for n in range(parts)]
    return [(position(b, url), b, bounds[n + 1] if n + 1 < parts else None) for n, b in enumerate(bounds)]


def read_source(source, wanted, saved):
    """The source's new state: {next, checked, slots}."""
    now = time.time()
    if saved and now - saved["checked"] < OLDEST_POSITION:
        slots, begin = saved["slots"], int((saved["checked"] - 3600) * MICRO)
        try:
            pieces = [read_section(saved["next"], begin, None, wanted)]
        except urllib.error.HTTPError as error:
            if error.code not in (400, 404, 410):
                raise
            return read_source(source, wanted, None)
    else:
        slots = {}
        plan = sections(source["slots"], min(30, max(1, source.get("megabytes", 0) // 3)))
        with ThreadPoolExecutor(6) as pool:
            pieces = list(pool.map(lambda part: read_section(*part, wanted), plan))
    newest = {}
    for changes, _ in pieces:
        for id, change in changes.items():
            if change[0] >= newest.get(id, (0,))[0]:
                newest[id] = change
    slots = {id: slot for id, slot in slots.items() if id not in newest and slot[1] > now and slot[0] in wanted}
    slots |= {id: slot for id, (_, slot) in newest.items() if slot and slot[1] > now}
    return dict(next=pieces[-1][1], checked=int(now), slots=slots)


# --- Files -------------------------------------------------------------------------------------------------------

def published(states, sources, wanted):
    """slots.json. Facilities are numbered, because their addresses are long and repeat."""
    until = time.time() + DAYS_AHEAD * DAY
    facilities = sorted(set().union(*wanted.values())) if wanted else []
    number = {id: n for n, id in enumerate(facilities)}
    return dict(
        about="Free courts and pitches in London, from OpenActive feeds licensed CC BY 4.0. See the README for credits.",
        columns=["id", "facility", "start", "end", "left", "price", "opens", "closes", "modified"],
        facilities=facilities,
        sources={s["id"]: dict(
            credit=s["credit"], next=states[s["id"]]["next"], checked=states[s["id"]]["checked"],
            slots=[[id, number[slot[0]]] + slot[1:] for id, slot in sorted(states[s["id"]]["slots"].items()) if slot[1] < until],
        ) for s in sources if s["id"] in states})


def main():
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)
    directory = json.load(open(os.path.join(HERE, "venues.json")))
    sources = [s for s in directory["sources"] if s["slots"]]
    source_of = {v["id"]: v["source"] for v in directory["venues"]}
    wanted = {s["id"]: set() for s in sources}
    for facility in directory["facilities"]:
        if facility["ids"]:
            wanted[source_of[facility["venue"]]].update(facility["ids"])

    path, saved = os.path.join(out, "state.json.gz"), {}
    if os.path.exists(path):
        with gzip.open(path, "rt") as file:
            saved = json.load(file)
        # New venues need a full read, because a feed's changes don't include their older slots.
        saved = {id: s for id, s in saved.items() if id in wanted and s.get("facilities") == sorted(wanted[id])}

    states, failed = {}, []
    def attempt(source):
        try:
            return source, read_source(source, wanted[source["id"]], saved.get(source["id"])), None
        except Exception as error:
            return source, None, error

    with ThreadPoolExecutor(len(sources) or 1) as pool:
        for source, state, error in pool.map(attempt, sources):
            id = source["id"]
            if error:
                failed.append(id)
                print(f"{id}: {error!r}", file=sys.stderr)
                # An older position still works: apps read on from it.
                if id in saved and time.time() - saved[id]["checked"] < OLDEST_POSITION:
                    states[id] = saved[id]
            else:
                state["facilities"] = sorted(wanted[id])
                states[id] = state
                print(f"{id}: {len(state['slots'])} free slots")

    if not states:
        sys.exit("no feed could be read")
    with gzip.open(path, "wt") as file:
        json.dump(states, file, separators=(",", ":"))
    with open(os.path.join(out, "slots.json"), "w") as file:
        json.dump(published(states, sources, wanted), file, separators=(",", ":"))
    print(f"slots.json: {os.path.getsize(os.path.join(out, 'slots.json')) // 1024} KB in {time.time() - started:.0f} s, {len(failed)} failed")


if __name__ == "__main__":
    main()
