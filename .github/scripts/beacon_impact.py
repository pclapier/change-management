#!/usr/bin/env python3
"""Enrich a pull request with Beacon lineage impact.

For every Airflow DAG file changed in the PR:
  1. read the files the DAG declares as inlets and outlets and resolve each to a Beacon dataset
  2. read upstream and downstream lineage (depth from .github/beacon.json)
  3. read the owners of every asset in that lineage
  4. write the result into the PR description, request the owners as reviewers,
     and flag assets that have no owner

Standard library only. Beacon API: /beacon/api/v2/public (Bearer token).
"""
import ast
import json
import os
import re
import subprocess
import sys
import urllib.error
import hashlib
import time
import urllib.parse
import urllib.request
from collections import deque
from pathlib import Path

MARKER = "<!-- beacon-impact -->"
BLOCK_END = "<!-- /beacon-impact -->"
BODY_LIMIT = 60000
ROOT = Path(__file__).resolve().parents[2]
CFG = json.loads((ROOT / ".github/beacon.json").read_text())
OWNER_MAP = json.loads((ROOT / ".github/beacon-owners.json").read_text()).get("owners", {})

BEACON = os.environ.get("BEACON_BASE_URL", CFG["base_url"]).rstrip("/") + "/beacon/api/v2/public"
BEACON_TOKEN = os.environ.get("BEACON_API_TOKEN", "")
GH_API = os.environ.get("GITHUB_API_URL", "https://api.github.com")
GH_TOKEN = os.environ.get("GITHUB_TOKEN", "")
REPO = os.environ.get("GITHUB_REPOSITORY", "")
PR = os.environ.get("PR_NUMBER", "")
PR_AUTHOR = os.environ.get("PR_AUTHOR", "")
DEPTH = int(CFG.get("depth", 3))
CALLS = []

def http(method, url, token, body=None, accept="application/json"):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Authorization", f"Bearer {token}")
    req.add_header("Accept", accept)
    if data:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read()
            return r.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        raw = e.read().decode(errors="replace")
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, {"message": raw[:500]}


def summarize(body):
    if not isinstance(body, dict):
        return ""
    if "edges" in body:
        return f"{len(body.get('nodes', []))} nodes, {len(body['edges'])} edges"
    if "items" in body:
        return f"{len(body['items'])} items"
    return f"owners: {len(body.get('owners') or [])}" if "owners" in body else ""


def beacon(path, **params):
    q = {k: v for k, v in params.items() if v is not None}
    url = f"{BEACON}{path}" + ("?" + urllib.parse.urlencode(q) if q else "")
    started = time.time()
    status, body = http("GET", url, BEACON_TOKEN)
    CALLS.append({"url": url, "status": status, "ms": int((time.time() - started) * 1000),
                  "digest": hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()[:10],
                  "shape": summarize(body)})
    if status != 200:
        raise RuntimeError(f"Beacon GET {path} returned {status}: {json.dumps(body)[:300]}")
    return body


def mask(token):
    return f"****{token[-4:]} (sha256 {hashlib.sha256(token.encode()).hexdigest()[:8]})" if token else "(none)"


def gh(method, path, body=None):
    return http(method, f"{GH_API}/repos/{REPO}{path}", GH_TOKEN, body, "application/vnd.github+json")


def enc(urn):
    return urllib.parse.quote(urn, safe="")


# ---------- changed DAGs -> Beacon jobs ----------

def changed_dags():
    """DAG files changed in the PR, plus DAGs that declare a changed data file as an inlet or outlet."""
    base, head = os.environ["BASE_SHA"], os.environ["HEAD_SHA"]
    out = subprocess.check_output(
        ["git", "diff", "--name-only", "--diff-filter=AMR", f"{base}...{head}"], cwd=ROOT, text=True)
    changed = set(out.splitlines())
    dags = {Path(p) for p in changed if p.startswith("dags/") and p.endswith(".py")}
    for dag_file in sorted((ROOT / "dags").glob("**/*.py")):
        relative = dag_file.relative_to(ROOT)
        if any(path in changed for _, path in dag_datasets(relative)):
            dags.add(relative)
    return sorted(dags)


def dag_datasets(dag_file):
    """(role, path) for every Dataset("platform", "path") the DAG file declares as inlets or outlets."""
    tree = ast.parse((ROOT / dag_file).read_text())
    found = []
    for call in ast.walk(tree):
        if not isinstance(call, ast.Call):
            continue
        for kw in call.keywords:
            if kw.arg in ("inlets", "outlets") and isinstance(kw.value, (ast.List, ast.Tuple)):
                for item in kw.value.elts:
                    if (isinstance(item, ast.Call) and len(item.args) >= 2
                            and isinstance(item.args[1], ast.Constant)):
                        found.append(("input" if kw.arg == "inlets" else "output", item.args[1].value))
    return list(dict.fromkeys(found))


def resolve_dataset(path):
    """Find the Beacon dataset whose name is this file path (any platform)."""
    want = path.lower()
    candidates, cursor = [], None
    for _ in range(5):
        page = beacon("/assets", q=Path(path).name, limit=100, cursor=cursor)
        candidates += page.get("items", [])
        cursor = page.get("next_cursor")
        if not cursor:
            break
    exact = [a for a in candidates
             if (a.get("urn") or "").lower().startswith("urn:li:dataset:(")
             and f",{want}," in (a.get("urn") or "").lower()]
    return exact[0] if exact else None


# ---------- lineage ----------

def hops(root, edges, direction):
    """Hop distance from root for every asset on one side of the lineage."""
    step = {}
    for e in edges:
        a, b = (e["downstream"], e["upstream"]) if direction == "upstream" else (e["upstream"], e["downstream"])
        step.setdefault(a, set()).add(b)
    dist, queue = {root: 0}, deque([root])
    while queue:
        cur = queue.popleft()
        if dist[cur] >= DEPTH:
            continue
        for nxt in step.get(cur, ()):
            if nxt not in dist:
                dist[nxt] = dist[cur] + 1
                queue.append(nxt)
    dist.pop(root)
    return dist


def describe(urn, node, detail):
    """Readable name, type and platform for a lineage node."""
    kind = detail.get("sub_type") or detail.get("type") or node.get("type") or ""
    platform = (detail.get("platform") or node.get("platform") or "").split(":")[-1]
    name = node.get("name") or detail.get("name") or urn
    if urn.startswith("urn:li:dataJob:"):
        # urn:li:dataJob:(urn:li:dataFlow:(<platform>,<flow>,<env>),<task>)
        inner = urn[urn.index("dataFlow:(") + 10:urn.index(")")]
        platform, flow = inner.split(",")[0], inner.split(",")[1]
        task = urn[urn.index(")") + 2:-1].split("/")[-1]
        name, kind = f"{re.sub(r'^.*\.(?:ec2|com|internal|local)_', '', flow)} / {task}", "Job"
    elif urn.startswith("urn:li:dataset:"):
        # urn:li:dataset:(urn:li:dataPlatform:<platform>,<qualified name>,<env>)
        qualified = urn[urn.index(",") + 1:urn.rindex(",")]
        platform = platform or urn.split("dataPlatform:")[1].split(",")[0]
        if name.startswith("urn:li:dataPlatform:"):
            name = qualified
        if platform in ("snowflake", "postgres", "databricks"):
            name = qualified.upper() if platform == "snowflake" else qualified
        kind = kind if kind != "dataset" else "Dataset"
    return name, kind, platform


def collapse_queries(edges):
    """Query nodes are how a table-to-table edge was derived, not assets. Bridge them."""
    is_q = lambda u: u.startswith("urn:li:query:")
    ins, outs = {}, {}
    for e in edges:
        if is_q(e["downstream"]):
            ins.setdefault(e["downstream"], []).append(e["upstream"])
        if is_q(e["upstream"]):
            outs.setdefault(e["upstream"], []).append(e["downstream"])
    out = [e for e in edges if not is_q(e["upstream"]) and not is_q(e["downstream"])]
    for q, ups in ins.items():
        out += [{"upstream": u, "downstream": d} for u in ups for d in outs.get(q, [])]
    return out


def bridge_jobs(edges):
    """Job nodes are how a dataset edge was made, not assets. Connect their inputs to their outputs."""
    is_job = lambda u: u.startswith("urn:li:dataJob:")
    ins, outs = {}, {}
    for e in edges:
        if is_job(e["downstream"]):
            ins.setdefault(e["downstream"], []).append(e["upstream"])
        if is_job(e["upstream"]):
            outs.setdefault(e["upstream"], []).append(e["downstream"])
    kept = [e for e in edges if not is_job(e["upstream"]) and not is_job(e["downstream"])]
    for job, ups in ins.items():
        kept += [{"upstream": u, "downstream": d} for u in ups for d in outs.get(job, [])]
    return [dict(t) for t in {tuple(sorted(e.items())) for e in kept}]


def internal_datasets(edges, inputs, outputs):
    """Datasets touched only by the DAG's own jobs (jobs that write its outputs or read its inputs) and not declared by the DAG: working tables inside a task."""
    declared = inputs | outputs
    own_jobs = {e["upstream"] for e in edges if e["downstream"] in outputs and e["upstream"].startswith("urn:li:dataJob:")}
    own_jobs |= {e["downstream"] for e in edges if e["upstream"] in inputs and e["downstream"].startswith("urn:li:dataJob:")}
    touching = {}
    for e in edges:
        for node, other in ((e["upstream"], e["downstream"]), (e["downstream"], e["upstream"])):
            touching.setdefault(node, set()).add(other)
    return {n for n, others in touching.items()
            if n.startswith("urn:li:dataset:") and n not in declared and others <= own_jobs}


def platform_of(urn):
    return urn.split("dataPlatform:")[1].split(",")[0] if urn.startswith("urn:li:dataset:") else ""


def impact_for(asset, inputs=frozenset(), outputs=frozenset()):
    urn = asset["urn"]
    graph = beacon(f"/lineage/{enc(urn)}", direction="both", depth=DEPTH)
    nodes = {n["urn"]: n for n in graph.get("nodes", [])}
    edges = collapse_queries(graph.get("edges", []))
    if os.environ.get("BEACON_DEBUG"):
        print("::group::lineage graph"); print(json.dumps(graph)); print("::endgroup::")
    result = {}
    internal = internal_datasets(graph.get("edges", []), inputs, outputs)
    for direction in ("upstream", "downstream"):
        rows = []
        reach = hops(urn, bridge_jobs(edges), direction)
        reach.update({u: d for u, d in hops(urn, edges, direction).items() if u.startswith("urn:li:dataJob:")})
        for u, d in reach.items():
            if u in internal:
                continue
            node = nodes.get(u, {"urn": u})
            try:
                detail = beacon(f"/assets/{enc(u)}")
            except RuntimeError as err:
                print(f"::warning::{err}")
                detail = {}
            name, kind, platform = describe(u, node, detail)
            rows.append({"urn": u, "name": name, "type": kind, "platform": platform,
                         "hop": d, "owners": detail.get("owners") or []})
        result[direction] = sorted(rows, key=lambda r: (r["hop"], r["type"] == "Job", r["name"]))
    return result


# ---------- owners ----------

def owner_id(urn):
    return urn.split(":")[-1]


_LOGINS = {}


def github_login(urn):
    """GitHub login for a Beacon owner.

    1. explicit entry in .github/beacon-owners.json
    2. otherwise the Beacon owner id itself (or the part before @ when it is an
       email), if that is a GitHub login with access to this repository
    """
    if urn in _LOGINS:
        return _LOGINS[urn]
    oid = owner_id(urn)
    login = OWNER_MAP.get(urn) or OWNER_MAP.get(oid)
    if not login:
        for guess in dict.fromkeys([oid, oid.split("@")[0]]):
            status, _ = gh("GET", f"/collaborators/{urllib.parse.quote(guess, safe='')}")
            if status == 204:
                login = guess
                break
    print(f"Beacon owner {urn} -> GitHub {login or 'no match'}")
    _LOGINS[urn] = login
    return login


def owner_cell(owners):
    if not owners:
        return "⚠️ **No owner**"
    parts = []
    for o in owners:
        login = github_login(o["urn"])
        label = f"@{login}" if login else f"`{owner_id(o['urn'])}`"
        role = (o.get("ownership_type") or "").split(":")[-1].replace("__system__", "").replace("_", " ")
        parts.append(f"{label} ({role})" if role else label)
    return ", ".join(dict.fromkeys(parts))


# ---------- output ----------

def table(rows):
    if not rows:
        return "_None within depth._\n"
    out = ["| Hop | Asset | Type | Platform | Owners |", "|:-:|---|---|---|---|"]
    for r in rows:
        out.append(f'| {r["hop"]} | `{r["name"]}` | {r["type"]} | {r["platform"]} | {owner_cell(r["owners"])} |')
    return "\n".join(out) + "\n"


def put_in_description(description, text):
    """Replace the block between the markers, or append it. The author's own text is kept."""
    if len(text) > BODY_LIMIT:
        text = text[:BODY_LIMIT] + "\n\n_Report cut: it was too long for a PR description. See the job summary of this run._"
    block = f"{MARKER}\n{text}\n{BLOCK_END}"
    start = description.find(MARKER)
    end = description.find(BLOCK_END, start) if start >= 0 else -1
    if start >= 0 and end >= 0:
        return description[:start] + block + description[end + len(BLOCK_END):]
    return (description.rstrip() + "\n\n" if description.strip() else "") + block


def main():
    if not BEACON_TOKEN:
        sys.exit("::error::BEACON_API_TOKEN secret is not set on this repository.")
    dag_files = changed_dags()
    if not dag_files:
        print("No DAG files changed.")
        return

    body = ["## Beacon impact analysis", ""]
    reviewers, unmapped, missing, blockers = set(), set(), [], []

    for dag_file in dag_files:
        declared = dag_datasets(dag_file)
        reads = [p for r, p in declared if r == "input"]
        writes = [p for r, p in declared if r == "output"]
        if not declared:
            body.append(f"### `{dag_file}`\n\n> [!NOTE]\n> No `inlets` or `outlets` found in this DAG, so there is nothing to look up in Beacon.\n")
            continue
        found = {path: resolve_dataset(path) for _, path in declared}
        unknown = [p for p in reads if not found[p]]
        body.append(f"### `{dag_file}`\n")
        body.append("**Reads** " + ", ".join(f"`{p}`" + (" (new, not in Beacon)" if p in unknown else "") for p in reads)
                    + "  \n**Writes** " + ", ".join(f"`{p}`" for p in writes) + "\n")
        if unknown:
            blockers += [f"{p} (not found in Beacon)" for p in unknown]
            body.append("> [!WARNING]\n> **Beacon has no lineage for " + ", ".join(f"`{p}`" for p in unknown)
                        + ".** What it feeds is unknown until the DAG runs. Treat everything this DAG writes as impacted: "
                        + ", ".join(f"`{p}`" for p in writes) + ".\n")

        in_urns = {found[p]["urn"] for p in reads if found[p]}
        out_urns = {found[p]["urn"] for p in writes if found[p]}
        impacts, tables = {}, []
        for role, path in declared:
            asset = found[path]
            if not asset:
                continue
            detail = beacon(f"/assets/{enc(asset['urn'])}")
            imp = impact_for(asset, in_urns, out_urns)
            impacts[path] = imp
            self_row = {"urn": asset["urn"], "name": path, "owners": detail.get("owners") or []}
            if not self_row["owners"]:
                blockers.append(path)
            for r in [self_row] + imp["upstream"] + imp["downstream"]:
                if not r["owners"]:
                    missing.append(r)
                for o in r["owners"]:
                    login = github_login(o["urn"])
                    (reviewers if login else unmapped).add(login or owner_id(o["urn"]))
            tables.append((role, path, self_row, imp))

        body.append("#### Downstream impact\n")
        for role, path, self_row, imp in tables:
            if role != "output":
                continue
            if imp["downstream"]:
                body.append(f"**{len(imp['downstream'])} assets can break** when `{path}` changes (owner: {owner_cell(self_row['owners'])})\n")
                body.append(table(imp["downstream"]))
            else:
                body.append(f"Nothing in Beacon reads `{path}` (depth {DEPTH}). Owner: {owner_cell(self_row['owners'])}\n")

        body.append("<details><summary>Upstream lineage as Beacon recorded it before this change</summary>\n")
        for role, path, self_row, imp in tables:
            body.append(f"**`{path}`**\n")
            body.append(table(imp["upstream"]))
        body.append("</details>\n")

    if missing:
        names = "\n".join(f"> - `{r['name']}`" for r in {r["urn"]: r for r in missing}.values())
        body.insert(3, f"> [!WARNING]\n> **{len({r['urn'] for r in missing})} affected assets have no owner in Beacon.** "
                       f"Nobody is accountable for approving their impact.\n{names}\n")

    blocking = bool(blockers) and CFG.get("block_when_changed_asset_has_no_owner", True)
    if blocking:
        names = ", ".join(f"`{b}`" for b in blockers)
        body.insert(3, f"> [!CAUTION]\n> **This PR is blocked.** A dataset this DAG reads or writes has no owner in Beacon: {names}.\n"
                       "> Assign an owner to the model in Beacon, then re-run the `Beacon impact analysis` check.\n")

    # request owners as reviewers (GitHub refuses the PR author and non-collaborators)
    requested, refused = [], []
    for login in sorted(reviewers - {PR_AUTHOR}):
        status, resp = gh("POST", f"/pulls/{PR}/requested_reviewers", {"reviewers": [login]})
        (requested if status == 201 else refused).append(login)
        if status != 201:
            print(f"::warning::Could not request @{login}: {status} {json.dumps(resp)[:200]}")

    body.append("### Evidence: Beacon API calls made by this check\n")
    body.append(f"Base `{BEACON}` · header `Authorization: Bearer {mask(BEACON_TOKEN)}` · "
                f"run {time.strftime('%Y-%m-%d %H:%M:%SZ', time.gmtime())} · every table above is built from these responses only.\n")
    body.append("<details><summary>" + f"{len(CALLS)} calls" + "</summary>\n")
    body.append("| # | Request | HTTP | ms | Response | sha256 |\n|:-:|---|:-:|--:|---|---|")
    for i, c in enumerate(CALLS, 1):
        body.append(f"| {i} | `GET {urllib.parse.unquote(c['url'].replace(BEACON, ''))}` | {c['status']} | {c['ms']} | {c['shape']} | `{c['digest']}` |")
    body.append("\n</details>\n")
    body.append("### Approvers\n")
    if requested:
        body.append("Review requested from asset owners: " + ", ".join(f"@{r}" for r in requested) + "\n")
    if PR_AUTHOR in reviewers:
        body.append(f"@{PR_AUTHOR} owns affected assets but is the PR author, so cannot be a reviewer.\n")
    if refused:
        body.append("Could not request (not a collaborator on this repo): " + ", ".join(f"`{r}`" for r in refused) + "\n")
    if unmapped:
        body.append("Beacon owners with no matching GitHub collaborator (add them to `.github/beacon-owners.json`): "
                    + ", ".join(f"`{u}`" for u in sorted(unmapped)) + "\n")
    if not (requested or refused or unmapped or PR_AUTHOR in reviewers):
        body.append("No owners found to request.\n")
    body.append(f"<sub>Source: Beacon REST API, lineage depth {DEPTH} · commit {os.environ['HEAD_SHA'][:7]}</sub>")
    text = "\n".join(body)

    status, pr = gh("GET", f"/pulls/{PR}")
    if status != 200:
        sys.exit(f"::error::Could not read PR {PR}: {status} {json.dumps(pr)[:300]}")
    status, resp = gh("PATCH", f"/pulls/{PR}", {"body": put_in_description(pr.get("body") or "", text)})
    if status != 200:
        sys.exit(f"::error::Could not write PR description: {status} {json.dumps(resp)[:300]}")

    # remove the comment older versions of this check posted
    _, comments = gh("GET", f"/issues/{PR}/comments?per_page=100")
    for c in comments or []:
        if (c.get("body") or "").startswith(MARKER) and BLOCK_END not in c["body"]:
            gh("DELETE", f"/issues/comments/{c['id']}")

    label = CFG.get("missing_owner_label")
    if label:
        if missing:
            gh("POST", "/labels", {"name": label, "color": "D93F0B", "description": "Beacon: an affected asset has no owner"})
            gh("POST", f"/issues/{PR}/labels", {"labels": [label]})
        else:
            gh("DELETE", f"/issues/{PR}/labels/{urllib.parse.quote(label)}")

    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        Path(summary).write_text(text)

    if blocking:
        sys.exit("::error title=Dataset of the changed DAG has no owner in Beacon::"
                 + ", ".join(blockers) + " has no owner in Beacon. Assign an owner, then re-run this check.")


if __name__ == "__main__":
    main()
