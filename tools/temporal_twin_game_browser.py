"""Disposable browser qualification helper, imported only by CI's native test."""
from contextlib import contextmanager
import os
import socket
import threading
import time


@contextmanager
def browser_game(app, twin, player, source):
    import uvicorn
    from playwright.sync_api import expect, sync_playwright
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        port = sock.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", access_log=False, lifespan="off"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        try:
            for _ in range(100):
                if server.started:
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError("disposable game server failed to start")
            with sync_playwright() as pw:
                executable = os.environ.get("QA_TWIN_CHROMIUM_EXECUTABLE")
                browser = pw.chromium.launch(headless=True, **({"executable_path": executable} if executable else {}))
                try:
                    page = browser.new_page(viewport={"width": 1280, "height": 900})
                    origin = f"http://127.0.0.1:{port}"
                    requests, errors = [], []
                    page.on("request", lambda request: requests.append(request.url))
                    page.on("pageerror", lambda error: errors.append(str(error)))
                    page.goto(origin + "/game")
                    assert page.locator(".login-intro img").evaluate("(img) => img.complete && img.naturalWidth > 0")
                    page.locator("#token").fill("not-a-valid-key")
                    page.get_by_role("button", name="Открыть двойника").click()
                    page.get_by_text("Не удалось открыть двойника.", exact=False).wait_for()
                    assert page.locator("#workspace").is_hidden()
                    page.locator("#twin").fill(twin)
                    page.locator("#token").fill(player)
                    page.get_by_role("button", name="Открыть двойника").click()
                    page.locator("#workspace").wait_for(state="visible")
                    assert page.locator("#token").input_value() == ""
                    page.locator(".hotspot.genome").wait_for(state="visible")
                    assert page.locator(".hotspot.genome").get_attribute("aria-pressed") == "true"
                    page.set_viewport_size({"width": 390, "height": 844})
                    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
                    page.set_viewport_size({"width": 1280, "height": 900})
                    page.get_by_role("button",name="Наблюдения",exact=True).click()
                    page.locator("#source-token").fill(source)
                    page.locator("#observed-at").fill("2000-01-01T01:00:00Z")
                    page.get_by_role("button", name="Передать наблюдение").click()
                    page.get_by_text("Наблюдение получено.").wait_for()
                    assert page.locator("#source-token").input_value() == ""
                    latest = page.locator("#history").input_value()
                    earlier = page.locator("#history option").nth(1).get_attribute("value")
                    assert earlier != latest and earlier is not None
                    page.get_by_role("button",name="Предыдущий снимок").click()
                    expect(page.locator("#history")).to_have_value(earlier)
                    page.get_by_role("button",name="Следующий снимок").click()
                    expect(page.locator("#history")).to_have_value(latest)
                    page.get_by_role("button",name="Машина времени",exact=True).click()
                    page.get_by_role("button",name="Сравнить",exact=True).click()
                    page.locator("#compare-result .difference").wait_for()
                    page.get_by_role("button",name="Организм",exact=True).click()
                    assert page.evaluate("localStorage.length === 0 && sessionStorage.length === 0")
                    yield page
                    assert not errors, errors
                    assert all(url.startswith(origin + "/") for url in requests)
                finally:
                    browser.close()
        finally:
            server.should_exit = True
            thread.join(10)
            if thread.is_alive():
                raise RuntimeError("disposable game server failed to stop")
