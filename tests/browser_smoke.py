"""Optional: pip install playwright; playwright install chromium; python tests/browser_smoke.py."""
import os
import json
import tempfile
from pathlib import Path
from playwright.sync_api import sync_playwright, expect

root=Path(__file__).resolve().parents[1]
with sync_playwright() as p:
    options={"headless":True}
    if os.environ.get("CHROMIUM_PATH"):
        options["executable_path"]=os.environ["CHROMIUM_PATH"]
    browser=p.chromium.launch(**options)
    page=browser.new_page(viewport={"width":1440,"height":1000},accept_downloads=True)
    errors=[]; external=[]
    page.on("pageerror",lambda exc: errors.append(str(exc)))
    page.on("console", lambda message: errors.append(message.text) if message.type=="error" else None)
    page.on("request",lambda req: external.append(req.url) if req.url.startswith(("http:","https:")) else None)
    page.goto((root/"index.html").as_uri())
    icon=page.locator('link[rel="icon"]').get_attribute("href")
    assert icon=="./assets/favicon.svg" and (root/icon).is_file()
    assert "22/22" in page.locator("#counter").inner_text()
    assert "Dead letter" in page.locator("#inspector").inner_text()
    if os.environ.get("CAPTURE")=="1": page.screenshot(path=str(root/"assets"/"console.png"),full_page=True)
    page.locator('[data-case="renewed"]').click()
    assert "18/22" in page.locator("#counter").inner_text()
    assert "extended its deadline" in page.locator("#case-note").inner_text()
    page.locator('[data-case="lease_expired"]').click()
    assert "20/22" in page.locator("#counter").inner_text()
    assert "retry" in page.locator("#inspector").inner_text().lower() or "Lease expired" in page.locator("#inspector").inner_text()
    page.locator('[data-seq="16"]').click()
    assert "16/22" in page.locator("#counter").inner_text()
    page.locator("#cursor").fill("22")
    page.get_by_role("button",name="thumb-410").click()
    assert "Not yet enqueued" not in page.locator("#inspector").inner_text()
    page.locator("#filter").check()
    assert all("#4" in text for text in page.locator("#events tr").all_inner_texts())
    page.locator("#reset").click()
    assert "0/22" in page.locator("#counter").inner_text()
    page.locator("#cursor").fill("22")
    assert "22/22" in page.locator("#counter").inner_text()
    assert "Succeeded" in page.locator("#inspector").inner_text()
    assert "lease_expired" in page.locator("#events").inner_text()
    with page.expect_download() as filtered:
        page.locator("#export").click()
    rows=json.loads(filtered.value.path().read_text(encoding="utf-8"))
    assert len(rows)==5 and {row["job_id"] for row in rows}=={4}
    page.locator("#filter").uncheck()
    assert "renewed" in page.locator("#events").inner_text()
    with page.expect_download() as info:
        page.locator("#export").click()
    assert info.value.suggested_filename=="queuelab-audit.json"
    assert len(json.loads(info.value.path().read_text(encoding="utf-8")))==22
    page.locator("#back").click()
    assert "21/22" in page.locator("#counter").inner_text()
    page.locator("#play").click()
    expect(page.locator("#counter")).to_contain_text("22/22")
    assert page.locator("#play").inner_text()=="▶ Play"
    page.set_viewport_size({"width":390,"height":844})
    page.locator("#filter").uncheck()
    assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
    if os.environ.get("CAPTURE")=="1": page.screenshot(path=str(root/"assets"/"mobile.png"),full_page=True)
    assert not errors, errors
    assert not external, external
    browser.close()
print("Browser smoke passed: replay, inspector, filtering, export, mobile overflow; zero external requests.")
