import json, os, sys, traceback

out = os.fdopen(os.dup(1), "w", encoding="utf-8")
os.dup2(2, 1)
sys.stdout = sys.stderr


def limit(n):
    try:
        import resource
        with open("/proc/self/statm") as f:
            used = int(f.read().split()[0]) * os.sysconf("SC_PAGE_SIZE")
        resource.setrlimit(resource.RLIMIT_AS, (used + n, used + n))
    except Exception:
        pass


def reply(m):
    try:
        text = json.dumps(m, allow_nan=False, ensure_ascii=False)
    except (TypeError, ValueError) as e:
        text = json.dumps({"error": "nojson", "message": str(e)})
    out.write(text + "\n")
    out.flush()


def fail(e):
    kind = "memory" if isinstance(e, MemoryError) else "raised"
    reply({
        "error": kind,
        "message": "".join(traceback.format_exception_only(type(e), e)).strip(),
        "trace": "".join(traceback.format_exception(type(e), e, e.__traceback__)).strip(),
    })


reply({"ok": "ready"})
scope = {"__name__": "__script__"}
for line in sys.stdin:
    m = json.loads(line)
    try:
        if "load" in m:
            limit(m["memory"])
            exec(compile(m["load"], "<script>", "exec"), scope)
            names = [k for k, v in scope.items() if callable(v) and not k.startswith("__")]
            reply({"ok": sorted(names)})
        else:
            reply({"ok": scope[m["call"]](*m["args"])})
    except BaseException as e:
        fail(e)
