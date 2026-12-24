"""README of backend-guard: examples load in Kong, every config field and metric is documented."""
import os, pathlib, re, subprocess, sys, tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
P = ROOT / "kong/plugins/backend-guard"
text = (P / "README.md").read_text()
bad = []

schema = (P / "schema.lua").read_text()
fields = re.findall(r"\{ (\w+) = (?:\{ type|typedefs\.(?:host|port|sni)|redis_record)", schema) + ["cluster_nodes"]
fields = [f for f in fields if f not in ("consumer", "protocols")]
if len(set(fields)) < 18:
    bad.append(f"the test found only {sorted(set(fields))} in schema.lua")
bad += [f"config field `{f}` is missing" for f in sorted(set(fields)) if f"`{f}`" not in text and f"`redis.{f}`" not in text]

names = re.findall(r'self\._prefix \.\. "(_\w+)"', (P / "metrics.lua").read_text())
if len(names) < 15:
    bad.append(f"the test found only {len(names)} metrics")
bad += [f"metric kong_backend_guard{n} is missing" for n in names if f"`kong_backend_guard{n}`" not in text]

NEED = ["KONG_NGINX_HTTP_LUA_SHARED_DICT", "enforce: false", "retries: 0", "proxy_ignore_client_abort", "WebSocket", "Retry-After",
        "guard_unavailable", "EVALSHA", "HGETALL", "rate-limiting", "Ingress Controller", "schema_version"]
bad += [f"`{n}` is not mentioned" for n in NEED if n not in text]

blocks = [b for b in re.findall(r"```yaml\n(.*?)```", text, re.S) if "_format_version" in b]
if len(blocks) < 2:
    bad.append("want at least two complete yaml examples (node and cluster scope)")
# The `redis:` snippets load too, inside a complete plugin config, and every mode has one.
snippets = [b for b in re.findall(r"```yaml\n(.*?)```", text, re.S) if b.startswith("redis:")]
modes = {m for b in blocks + snippets for m in re.findall(r"mode: (\w+)", b)}
bad += [f"no yaml example for redis mode {m}" for m in ("standalone", "sentinel", "cluster") if m not in modes]
# A copy install needs one directory: all Lua code of the plugin is in it.
if "kong/plugins/backend-guard/" not in text.split("## Install")[1].split("\n## ")[0]:
    bad.append("Install does not name kong/plugins/backend-guard/")
bad += [f"{f.relative_to(ROOT)} is outside the plugin directory" for f in sorted((ROOT / "kong").rglob("*.lua")) if P not in f.parents]

HEAD = """_format_version: "3.0"
plugins:
  - name: backend-guard
    config:
      limit: 100
      limit_scope: cluster
      hold_timeout: 1
"""
for n, b in enumerate(blocks + [HEAD + "".join(f"      {l}\n" for l in s.splitlines()) for s in snippets]):
    with tempfile.TemporaryDirectory(dir=pathlib.Path.home() / ".cache") as d:
        d = pathlib.Path(d)
        d.chmod(0o755)
        (d / "kong.yml").write_text(b)
        r = subprocess.run(["docker", "run", "--rm", "-v", f"{ROOT}:/w:ro", "-v", f"{d}:/c:ro", "-e", "KONG_DATABASE=off",
            "-e", "KONG_PLUGINS=bundled,backend-guard", "-e", "KONG_LUA_PACKAGE_PATH=/w/?.lua;/w/spec/backend-guard/vendor/?.lua;;",
            os.environ.get("KONG_IMAGE", "kong:3.9.1"), "kong", "config", "parse", "/c/kong.yml"], capture_output=True, text=True)
        if r.returncode or "parse successful" not in r.stdout + r.stderr:
            bad.append(f"yaml example {n + 1}: {(r.stdout + r.stderr).strip()[-500:]}")

print("\n".join(bad) or f"ok: {len(blocks)} examples, {len(snippets)} redis snippets, {len(set(fields))} fields, {len(names)} metrics")
sys.exit(bool(bad))
