from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

try:
    import yaml
except ImportError:
    sys.exit("Brak PyYAML. Zainstaluj: sudo apt install -y python3-yaml")

log = logging.getLogger("upf-autoscaler")


def cpu_to_millicores(value) -> int:
    v = str(value).replace(" ", "")
    if v in ("", "0"):
        return 0
    if v.endswith("m"):
        return int(float(v[:-1]))
    return int(float(v) * 1000)


_MEM_UNITS = [
    ("Ki", 1024), ("Mi", 1024 ** 2), ("Gi", 1024 ** 3), ("Ti", 1024 ** 4),
    ("K", 1000), ("M", 1000 ** 2), ("G", 1000 ** 3), ("T", 1000 ** 4),
]


def mem_to_bytes(value) -> int:
    v = str(value).replace(" ", "")
    if v in ("", "0"):
        return 0
    for unit, mult in _MEM_UNITS:
        if v.endswith(unit):
            return int(float(v[: -len(unit)]) * mult)
    return int(float(v))


def prometheus_query(base_url: str, query: str, timeout: int) -> float:
    url = base_url.rstrip("/") + "/api/v1/query?" + urllib.parse.urlencode({"query": query})
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    if payload.get("status") != "success":
        raise RuntimeError("Zapytanie Prometheus nieudane: %s" % payload)
    result = payload.get("data", {}).get("result", [])
    if not result:
        log.warning("Prometheus nie zwrocil danych dla: %s (przyjmuje 0)", query)
        return 0.0
    return float(result[0]["value"][1])


def kubectl(args: list[str]) -> str:
    p = subprocess.run(["kubectl", *args], capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError("kubectl %s\n%s" % (" ".join(args), p.stderr.strip()))
    return p.stdout


def find_upf_pod(ns: str, selector: str) -> str:
    out = kubectl([
        "get", "pods", "-n", ns, "-l", selector,
        "--field-selector=status.phase=Running",
        "-o", "jsonpath={.items[0].metadata.name}",
    ]).strip()
    if not out:
        raise RuntimeError("Nie znaleziono running poda UPF (ns=%s, -l %s)" % (ns, selector))
    return out


def _parse_resources(r: dict) -> dict:
    req = (r.get("requests") or {})
    lim = (r.get("limits") or {})
    return {
        "cpu_req_str": req.get("cpu", "0"), "cpu_req_m": cpu_to_millicores(req.get("cpu", "0")),
        "mem_req_str": req.get("memory", "0"), "mem_req_b": mem_to_bytes(req.get("memory", "0")),
        "cpu_lim_str": lim.get("cpu", "0"), "cpu_lim_m": cpu_to_millicores(lim.get("cpu", "0")),
        "mem_lim_str": lim.get("memory", "0"), "mem_lim_b": mem_to_bytes(lim.get("memory", "0")),
    }


def get_current_resources(ns: str, pod: str, container: str) -> dict:
    obj = json.loads(kubectl(["get", "pod", pod, "-n", ns, "-o", "json"]))
    for s in obj.get("status", {}).get("containerStatuses", []):
        if s.get("name") == container:
            r = s.get("resources") or {}
            if r.get("requests") or r.get("limits"):
                return _parse_resources(r)
    for c in obj["spec"]["containers"]:
        if c["name"] == container:
            return _parse_resources(c.get("resources") or {})
    raise RuntimeError("Kontener %s nie znaleziony w podzie %s" % (container, pod))


def pick_tier_by(value: float, tiers: list[dict], key: str) -> dict:
    for tier in tiers:
        if value <= tier[key]:
            return tier
    return tiers[-1]


def choose_tier(policy: dict, sessions: float, cpu_m: float):
    tiers = policy["tiers"]
    t_sess = pick_tier_by(sessions, tiers, "sessions_max")
    if policy.get("combine", "max") == "max" and all("cpu_usage_max_m" in t for t in tiers):
        t_cpu = pick_tier_by(cpu_m, tiers, "cpu_usage_max_m")
        idx = max(tiers.index(t_sess), tiers.index(t_cpu))
        driver = "sesje" if tiers.index(t_sess) >= tiers.index(t_cpu) else "CPU UPF"
        return tiers[idx], driver
    return t_sess, "sesje"


def decide_targets(policy: dict, tier: dict, cur: dict):
    cpu_pol = policy.get("cpu_policy", "bidirectional")
    mem_pol = policy.get("memory_policy", "increase_only")
    treq, tlim = tier["requests"], tier["limits"]

    def cpu_t(tier_str, cur_m, cur_str):
        if cpu_pol == "increase_only":
            return tier_str if cpu_to_millicores(tier_str) > cur_m else cur_str
        return tier_str

    def mem_t(tier_str, cur_b, cur_str):
        if mem_pol == "increase_only":
            return tier_str if mem_to_bytes(tier_str) > cur_b else cur_str
        return tier_str

    target = {
        "cpu_req": str(cpu_t(str(treq["cpu"]), cur["cpu_req_m"], cur["cpu_req_str"])),
        "mem_req": str(mem_t(str(treq["memory"]), cur["mem_req_b"], cur["mem_req_str"])),
        "cpu_lim": str(cpu_t(str(tlim["cpu"]), cur["cpu_lim_m"], cur["cpu_lim_str"])),
        "mem_lim": str(mem_t(str(tlim["memory"]), cur["mem_lim_b"], cur["mem_lim_str"])),
    }
    mem_suppressed = mem_pol == "increase_only" and mem_to_bytes(str(tlim["memory"])) < cur["mem_lim_b"]
    return target, mem_suppressed


def needs_patch(target: dict, cur: dict) -> bool:
    return (
        cpu_to_millicores(target["cpu_req"]) != cur["cpu_req_m"]
        or mem_to_bytes(target["mem_req"]) != cur["mem_req_b"]
        or cpu_to_millicores(target["cpu_lim"]) != cur["cpu_lim_m"]
        or mem_to_bytes(target["mem_lim"]) != cur["mem_lim_b"]
    )


def would_change_qos(target: dict) -> bool:
    same_cpu = cpu_to_millicores(target["cpu_req"]) == cpu_to_millicores(target["cpu_lim"])
    same_mem = mem_to_bytes(target["mem_req"]) == mem_to_bytes(target["mem_lim"])
    return same_cpu and same_mem


def apply_resize(ns: str, pod: str, container: str, target: dict) -> None:
    body = {
        "spec": {
            "containers": [{
                "name": container,
                "resources": {
                    "requests": {"cpu": target["cpu_req"], "memory": target["mem_req"]},
                    "limits": {"cpu": target["cpu_lim"], "memory": target["mem_lim"]},
                },
            }]
        }
    }
    kubectl(["patch", "pod", pod, "-n", ns, "--subresource", "resize",
             "--patch", json.dumps(body, separators=(",", ":"))])


def reconcile(intent_path: Path) -> int:
    intent = yaml.safe_load(intent_path.read_text(encoding="utf-8"))
    ctrl, tgt, prom, policy = intent["controller"], intent["target"], intent["prometheus"], intent["policy"]

    logging.getLogger().setLevel(getattr(logging, str(ctrl.get("log_level", "INFO")).upper(), logging.INFO))
    interval = int(ctrl.get("interval_seconds", 30))
    dry_run = bool(ctrl.get("dry_run", True))
    ns, container, selector = str(tgt["namespace"]), str(tgt["container"]), str(tgt["pod_selector"])
    timeout = int(prom.get("timeout_seconds", 5))

    sessions = prometheus_query(str(prom["base_url"]), str(prom["sessions_query"]), timeout)
    cpu_cores = 0.0
    if prom.get("cpu_query"):
        cpu_cores = prometheus_query(str(prom["base_url"]), str(prom["cpu_query"]), timeout)
    cpu_m = cpu_cores * 1000.0

    pod = find_upf_pod(ns, selector)
    cur = get_current_resources(ns, pod, container)
    tier, driver = choose_tier(policy, sessions, cpu_m)
    target, mem_suppressed = decide_targets(policy, tier, cur)

    log.info("sesje=%s cpu_upf=%.1fm | tier=%s (decyduje: %s)", sessions, cpu_m, tier["name"], driver)
    log.info(
        "obecnie lim[cpu=%s mem=%s] -> docelowo lim[cpu=%s mem=%s] req[cpu=%s mem=%s] dry_run=%s",
        cur["cpu_lim_str"], cur["mem_lim_str"],
        target["cpu_lim"], target["mem_lim"], target["cpu_req"], target["mem_req"], dry_run,
    )
    if mem_suppressed:
        log.info("  -> RAM mial spasc do %s, pomijam (memory_policy=increase_only)", tier["limits"]["memory"])

    if not needs_patch(target, cur):
        log.info("  -> brak zmian, pod juz w tierze %s", tier["name"])
        return interval
    if would_change_qos(target):
        log.error("  -> POMINIETO: requests==limits zmienilyby QoS na Guaranteed (in-place zabronione). Popraw tiery.")
        return interval

    if dry_run:
        log.info("  -> [dry_run] patch pominiety (ustaw dry_run: false zeby zadzialac)")
    else:
        apply_resize(ns, pod, container, target)
        log.info("  -> RESIZE zastosowany na podzie %s (tier %s)", pod, tier["name"])
    return interval


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")
    ap = argparse.ArgumentParser(description="Intent-based UPF vertical autoscaler (Open5GS/k3s).")
    ap.add_argument("--intent", default="intent.yaml")
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args()
    intent_path = Path(args.intent)

    log.info("Start kontrolera UPF autoscaler (intent=%s)", intent_path)
    while True:
        interval = 30
        try:
            interval = reconcile(intent_path)
        except Exception as exc:
            log.error("Iteracja nieudana: %s", exc)
        if args.once:
            break
        time.sleep(interval)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())