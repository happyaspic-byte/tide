#!/usr/bin/env python3
"""Check the embedded dashboard using Playwright and an isolated local node."""

import argparse
import os
import tempfile
from pathlib import Path

from bench_sync import node, wait_for
from playwright.sync_api import expect, sync_playwright


def check(binary, chromium):
    with tempfile.TemporaryDirectory(prefix="tide-ui-") as work, sync_playwright() as pw:
        root = Path(work).resolve()
        folder = root / "문서"
        folder.mkdir()
        for i in range(51):
            (folder / f"{i:03}.txt").write_text(f"item {i}")
        note = folder / "0'자료 & 기록.txt"
        note.write_bytes(b"before")
        removed = folder / "removed.txt"
        removed.write_bytes(b"gone")

        with node(binary, root, "ui") as server:
            fid = server("folders", {"name": "Jun's 문서", "path": str(folder)})["id"]
            note.write_bytes(b"after")
            removed.unlink()
            server(f"folders/{fid}/rescan", {})
            browser = pw.chromium.launch(executable_path=chromium, headless=True)
            page = browser.new_page(viewport={"width": 1280, "height": 850})
            errors = []
            page.on("pageerror", lambda e: errors.append(str(e)))
            page.goto(f"http://127.0.0.1:{server.port}/")

            def button(name):
                return page.get_by_role("button", name=name, exact=True)

            rows = page.locator("#fileRows .file-row")
            button("파일 보기").click()
            expect(rows).to_have_count(50)
            button("다음").click()
            expect(rows).to_have_count(2)
            button("이전").click()
            expect(rows).to_have_count(50)
            page.locator("#showDeleted").check()
            expect(rows).to_have_count(1)
            expect(rows).to_contain_text(removed.name)
            page.locator("#showDeleted").uncheck()
            rows.filter(has_text=note.name).get_by_role("button", name="이력").click()
            page.once("dialog", lambda d: d.accept())
            button("이 버전으로 복원").first.click()
            wait_for(lambda: note.read_bytes() == b"before", 5)

            toast = page.locator("#toast")
            button("청크 정리").click()
            expect(toast).to_contain_text("정리할 청크가 없습니다")
            orphan = root / "ui" / "folders" / fid / "chunks" / "ab" / ("ab" * 32)
            orphan.parent.mkdir(exist_ok=True)
            orphan.write_bytes(b"orphan")
            os.utime(orphan, (1, 1))
            page.once("dialog", lambda d: d.dismiss())
            button("청크 정리").click()
            expect(toast).to_contain_text("청크 정리를 취소했습니다")
            if not orphan.exists():
                raise AssertionError("dismissed cleanup removed the chunk")
            page.once("dialog", lambda d: d.accept())
            button("청크 정리").click()
            expect(toast).to_contain_text("청크 1개를 정리해")
            if orphan.exists():
                raise AssertionError("approved cleanup left the orphan behind")

            for width in (1280, 390, 320):
                page.set_viewport_size({"width": width, "height": 800})
                actual = page.evaluate("document.documentElement.scrollWidth")
                if actual > width:
                    raise AssertionError(f"horizontal overflow at {width}px: {actual}px")
            prompts = []

            def dismiss(dialog):
                prompts.append(dialog.message)
                dialog.dismiss()

            page.once("dialog", dismiss)
            page.locator("#folders").get_by_role("button", name="제거").click()
            if len(prompts) != 1 or "Jun's" not in prompts[0] or not server()["folders"]:
                raise AssertionError("expected a cancellable removal with the full name")
            if errors:
                raise AssertionError(errors)
            browser.close()
            print("Dashboard OK: pages, deleted filter, restore, cleanup, cancellation, 3 widths")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/tide"))
    parser.add_argument("--chromium", help="optional path to an installed Chromium executable")
    options = parser.parse_args()
    check(options.binary, options.chromium)
