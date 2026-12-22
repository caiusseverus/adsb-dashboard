"""Exploratory rolling association. No positions, target histories or truth as inputs."""
from itertools import combinations

from radar.localise_observations import _group_sites
from localise_bearing_report import residual
from localise_snapshot import fit_rays, distance_m, WINDOW_US
from localise_support import crossing

MAX_RAYS = 24
MAX_SEEDS = 120


def options(record, singles):
    event = record["strict"]
    single = event["replies"] == 1
    if event["usable"] or (single and not singles):
        return []
    rays = []
    for candidate in record["rays"]:
        # Keep the existing special checks for these two lanes in the strict path.
        if candidate["radar_id"] in (24, 25):
            continue
        turns = candidate["turns"]
        if single:
            # A singleton has no observed pulse interval. Require repeated turns.
            if turns < 2:
                continue
            weight = .45 + .08 * min(turns, 4)
        else:
            if not (candidate["pattern"] or candidate["sorted"] or turns >= 2):
                continue
            weight = .55 + .15*candidate["pattern"] + .15*candidate["sorted"] + .05*min(turns, 3)
        if candidate["jitter_deg"] > 10:
            weight *= .6
        rays.append(dict(candidate, seq=event["seq"], code=event["code"], single=single,
                         centroid_us=event["centroid_us"], weight=weight))
    return rays


def beam_error(ray, point):
    error = residual(ray, point)
    return abs(error) if error is not None else 180.


def associate(point, strict, alternatives, sites):
    """Each burst gets an unknown option. Never give a site two votes."""
    if any(beam_error(e, point) > 10 for e in strict):
        return None
    used = {sites[r["radar_id"]] for r in strict}
    codes = {r["code"] for r in strict}
    votes = []
    for group in alternatives:
        ranked = sorted(((r["weight"] - (beam_error(r, point)/6)**2, r)
                         for r in group), key=lambda item: -item[0])
        value, ray = ranked[0]
        if value < .25 or (len(ranked) > 1 and value-ranked[1][0] < .2):
            continue
        votes.append((value, ray))
    chosen, score = [], 0.
    for value, ray in sorted(votes, key=lambda item: -item[0]):
        site = sites[ray["radar_id"]]
        if site in used or ray["code"] in codes:
            continue
        chosen.append(ray)
        used.add(site)
        codes.add(ray["code"])
        score += value
    if not chosen or len(codes) < 3:
        return None
    # With fewer than two strict sites, avoid building an entire fix from
    # coincidences between single replies.
    if len(strict) < 2 and len(strict) + sum(not r["single"] for r in chosen) < 2:
        return None
    score -= sum((beam_error(r, point)/6)**2 for r in strict)
    return score, chosen


def resolve(strict, alternatives, reference_us):
    """Bounded forward intersections, competition between locations, then robust fit."""
    alternatives = [g for g in alternatives if g]
    soft = [e for group in alternatives for e in group]
    if not soft or len({r["code"] for r in strict+soft}) < 3:
        return None, "insufficient"
    if len(soft) > MAX_RAYS:
        return None, "budget"
    sites = _group_sites({r["radar_id"]: (r["lat"], r["lon"]) for r in strict+soft}, {})
    if len({sites[e["radar_id"]] for e in strict}) < len(strict):
        return None, "site_overlap"
    # Two or more strict rays already furnish independent geometry. Otherwise
    # enumerate candidate pairs, never two interpretations of the same event.
    pool = strict if len(strict) >= 2 else strict+soft
    hypotheses = {}
    seeds = 0
    for a, b in combinations(pool, 2):
        if a["code"] == b["code"] or sites[a["radar_id"]] == sites[b["radar_id"]]:
            continue
        seeds += 1
        if seeds > MAX_SEEDS:
            return None, "budget"
        point = crossing(a, b)
        if point is None:
            continue
        match = associate(point, strict, alternatives, sites)
        if match is None:
            continue
        value, chosen = match
        key = tuple(sorted((r["seq"], r["radar_id"]) for r in chosen))
        if key not in hypotheses or value > hypotheses[key][0]:
            hypotheses[key] = value, chosen, point
    if not hypotheses:
        return None, "no_consensus"
    ranked = sorted(hypotheses.values(), key=lambda h: -h[0])
    value, chosen, seed = ranked[0]
    if any(value-other < .4 and distance_m(seed, p) > 10000 for other, _, p in ranked[1:]):
        return None, "competing_locations"
    fit = fit_rays(strict+chosen, reference_us)
    if "point" not in fit:
        return None, fit["reason"]
    # A selected candidate must survive prediction from other sites without
    # voting for its own identity. No fitted ellipse or confidence promotion.
    for test in chosen:
        others = strict+[r for r in chosen if r is not test]
        if not any((p := crossing(a,b)) is not None and distance_m(p,fit["point"]) <= 20000
                   and beam_error(test,p) <= 6 for a,b in combinations(others,2)):
            return None, "unsupported"
    fit.update(reference_us=reference_us, inputs=[r["seq"] for r in strict+chosen],
               strict_count=len(strict), assignments=[(r["seq"],r["radar_id"]) for r in chosen],
               singles=sum(r["single"] for r in chosen), uncertainty="unvalidated")
    return fit, "joint"


def joint_window(records, baseline, anchor, singles):
    """Retain contradictions and the strict result if no unique hypothesis survives."""
    if baseline["reason"] not in ("insufficient_sites", "tentative"):
        return baseline, "strict_rejection"
    events = {r["strict"]["seq"]:r["strict"] for r in records}
    strict = [events[seq] for seq in baseline["inputs"]]
    groups = [options(r, singles) for r in records
              if 0 <= anchor-r["strict"]["centroid_us"] <= WINDOW_US]
    fit, reason = resolve(strict, groups, anchor)
    if fit is None:
        return baseline, reason
    if not any(events[seq]["centroid_us"] == anchor for seq in fit["inputs"]):
        return baseline, "stale"
    if "point" in baseline and distance_m(fit["point"], baseline["point"]) > 20000:
        return baseline, "unstable"
    return fit, reason
