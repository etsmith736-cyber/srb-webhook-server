"""Stubbed tests: /zoom-register-uk uses ZOOM_WEBINAR_ID_UK; /zoom-register-usa still uses ZOOM_WEBINAR_ID_USA."""
import sys, types, os, asyncio

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
os.environ.setdefault("SPREADSHEET_ID", "test")
for name in ["uvicorn", "requests", "stripe"]:
    sys.modules.setdefault(name, types.ModuleType(name))
fastapi = types.ModuleType("fastapi")
class _App:
    def __getattr__(self, k):
        def deco(*a, **kw):
            def inner(f): return f
            return inner
        return deco
fastapi.FastAPI = lambda *a, **kw: _App()
fastapi.Request = object
sys.modules["fastapi"] = fastapi
resp = types.ModuleType("fastapi.responses")
class JSONResponse:
    def __init__(self, content=None, status_code=200): self.content, self.status_code = content, status_code
resp.JSONResponse = JSONResponse
sys.modules["fastapi.responses"] = resp
gapi = types.ModuleType("googleapiclient")
disc = types.ModuleType("googleapiclient.discovery"); disc.build = lambda *a, **kw: None
errs = types.ModuleType("googleapiclient.errors")
class HttpError(Exception): pass
errs.HttpError = HttpError
sys.modules.update({"googleapiclient": gapi, "googleapiclient.discovery": disc, "googleapiclient.errors": errs})
g = types.ModuleType("google"); go = types.ModuleType("google.oauth2")
sa = types.ModuleType("google.oauth2.service_account")
sa.Credentials = types.SimpleNamespace(from_service_account_info=lambda *a, **kw: None)
sys.modules.update({"google": g, "google.oauth2": go, "google.oauth2.service_account": sa})

import server  # noqa: E402

class Req:
    def __init__(self, body): self._b = body
    async def json(self): return self._b

calls = []
server.register_zoom_webinar = lambda f, l, e, webinar_id="": calls.append(webinar_id) or {"join_url": "https://zoom.us/w/" + webinar_id}
server.update_ghl_contact_zoom_link = lambda cid, url: None
body = {"first_name": "Test", "email": "t@example.com", "contact_id": "abc"}
PASS = FAIL = 0
def check(name, cond):
    global PASS, FAIL
    print(("PASS " if cond else "FAIL ") + name); PASS += cond; FAIL += (not cond)

server.ZOOM_WEBINAR_ID_USA, server.ZOOM_WEBINAR_ID_UK = "111", "222"
r = asyncio.run(server.zoom_register_usa(Req(body)))
check("usa uses USA id", r.status_code == 200 and calls[-1] == "111")
r = asyncio.run(server.zoom_register_uk(Req(body)))
check("uk uses UK id", r.status_code == 200 and calls[-1] == "222" and r.content["join_url"].endswith("222"))
server.ZOOM_WEBINAR_ID_UK = ""
n = len(calls)
r = asyncio.run(server.zoom_register_uk(Req(body)))
check("uk without var -> 500, no registration", r.status_code == 500 and "ZOOM_WEBINAR_ID_UK" in r.content["detail"] and len(calls) == n)
r = asyncio.run(server.zoom_register_usa(Req({"email": "x@y.z"})))
check("missing fields -> 400", r.status_code == 400)
print(PASS, "passed,", FAIL, "failed"); sys.exit(1 if FAIL else 0)
