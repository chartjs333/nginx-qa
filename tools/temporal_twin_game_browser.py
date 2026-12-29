"""Disposable browser qualification helper, imported only by CI's native test."""
from contextlib import contextmanager
import socket
import threading
import time


@contextmanager
def browser_game(app, twin, player, source):
    import uvicorn
    from playwright.sync_api import sync_playwright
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
                browser = pw.chromium.launch(headless=True)
                try:
                    page = browser.new_page(viewport={"width": 1080, "height": 900})
                    page.goto(f"http://127.0.0.1:{port}/game")
                    page.locator("#twin").fill(twin)
                    page.locator("#token").fill(player)
                    page.get_by_role("button", name="Открыть двойника").click()
                    page.locator("#workspace").wait_for(state="visible")
                    page.locator("#source-token").fill(source)
                    page.locator("#observed-at").fill("2000-01-01T01:00:00Z")
                    page.get_by_role("button", name="Передать наблюдение").click()
                    page.get_by_text("Наблюдение получено.").wait_for()
                    yield page
                finally:
                    browser.close()
        finally:
            server.should_exit = True
            thread.join(10)
            if thread.is_alive():
                raise RuntimeError("disposable game server failed to stop")
