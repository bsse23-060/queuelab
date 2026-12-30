"""Optional: pip install playwright; playwright install chromium; python tests/browser_smoke.py."""
import os
import json
import tempfile
import subprocess
import sys
from pathlib import Path
from playwright.sync_api import sync_playwright, expect

root=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root))
from queue_lab import Queue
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
    # Exercise the real persisted SQLite API with absolute epoch timestamps.
    with tempfile.TemporaryDirectory() as tmp:
        ticks=[1700000000]
        q=Queue(Path(tmp)/'test.db',lambda:ticks[0])
        q.enqueue('test-<img>','digest',{'document':'boundary audit'})
        ticks[0]+=2
        q.step('worker-A')
        records=q.events()
    page.locator('#load-replay').set_input_files({'name':'audit.json','mimeType':'application/json','buffer':json.dumps(records).encode()})
    expect(page.locator('#import-status')).to_contain_text('Audit loaded')
    expect(page.locator('#counter')).to_contain_text('3/3 · t+2s')
    assert 'test-<img>' in page.locator('#timeline').inner_text()
    assert page.locator('#timeline img').count()==0
    with page.expect_download() as actual:
        page.locator('#export').click()
    assert json.loads(actual.value.path().read_text())==records
    page.locator('#load-replay').set_input_files({'name':'broken.json','mimeType':'application/json','buffer':b'[{}]'})
    expect(page.locator('#import-status')).to_contain_text('Import rejected')
    expect(page.locator('#counter')).to_contain_text('3/3')
    # Well-shaped but impossible histories must not replace the current replay.
    forged=json.loads(json.dumps(records))
    forged[0]['snapshot'].update(state='succeeded', result='{}')
    page.locator('#load-replay').set_input_files({'name':'forged.json','mimeType':'application/json','buffer':json.dumps(forged).encode()})
    expect(page.locator('#import-status')).to_contain_text('Invalid queue state transition at event 1')
    expect(page.locator('#counter')).to_contain_text('3/3')
    forged=json.loads(json.dumps(records))
    forged[2]['snapshot']['payload']='{"document":"changed"}'
    page.locator('#load-replay').set_input_files({'name':'changed.json','mimeType':'application/json','buffer':json.dumps(forged).encode()})
    expect(page.locator('#import-status')).to_contain_text('Invalid queue state transition at event 3')
    expect(page.locator('#counter')).to_contain_text('3/3')
    # End-to-end evidence fidelity: queue API -> SQLite -> actual CLI export ->
    # file picker -> job selector / cursor / export. JS Number cannot represent
    # either ID exactly, and a 321-digit integer would stringify as null.
    with tempfile.TemporaryDirectory() as tmp:
        path=Path(tmp)/'evidence.db'
        q=Queue(path,lambda:1700000000)
        q.enqueue('exact-identifiers','digest',{'shipment_id':9007199254740993,
                  'huge':10**320,'label':'<b>literal</b> & braces { }'})
        q.finish(q.claim('worker-A'),result={'receipt_id':9007199254740995})
        q.enqueue('committed-null','digest',{})
        q.finish(q.claim('worker-B'),result=None)
        audit_bytes=subprocess.check_output([sys.executable,str(root/'queue_lab.py'),
                                             '--db',str(path),'events'])
    exact=json.loads(audit_bytes)
    page.locator('#load-replay').set_input_files({'name':'evidence.json','mimeType':'application/json','buffer':audit_bytes})
    expect(page.locator('#counter')).to_contain_text('6/6')
    payload=page.locator('#payload-json')
    result=page.locator('#result-json')
    assert payload.text_content()==exact[2]['snapshot']['payload']
    assert result.text_content()==exact[2]['snapshot']['result']
    assert payload.locator('b').count()==0
    page.get_by_role('button',name='committed-null',exact=True).click()
    assert result.text_content()=='null'  # successful JSON null
    page.locator('#cursor').fill('5')
    assert result.text_content()=='No result committed.'  # SQL NULL
    page.locator('#cursor').fill('6')
    page.get_by_role('button',name='exact-identifiers',exact=True).click()
    page.locator('#filter').check()
    with page.expect_download() as exported:
        page.locator('#export').click()
    assert json.loads(exported.value.path().read_bytes())==exact[:3]
    assert payload.text_content()==exact[2]['snapshot']['payload']
    page.set_viewport_size({'width':390,'height':844})
    assert page.evaluate('document.documentElement.scrollWidth === innerWidth')
    page.locator('#load-demo').click()
    assert 'shipment_id' not in page.locator('#payload-json').text_content()
    expect(page.locator('#counter')).to_contain_text('22/22')
    page.set_viewport_size({"width":390,"height":844})
    page.locator("#filter").uncheck()
    assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
    if os.environ.get("CAPTURE")=="1": page.screenshot(path=str(root/"assets"/"mobile.png"),full_page=True)
    assert not errors, errors
    assert not external, external
    browser.close()
print("Browser smoke passed: replay, inspector, filtering, export, mobile overflow; zero external requests.")
