#!/usr/bin/env python3
"""Check the embedded dashboard using Playwright and an isolated local node."""

import argparse
import os
import tempfile
from pathlib import Path

from bench_sync import node, wait_for
from playwright.sync_api import expect, sync_playwright


def check(binary, chromium, screenshot=None):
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

            def folder_action(name):
                page.locator('#folders summary').first.click()
                button(name).click()

            if screenshot:
                expect(button('파일 보기')).to_be_visible()
                page.screenshot(path=screenshot.with_suffix('.overview.png'), full_page=True)
                page.set_viewport_size({'width': 390, 'height': 844})
                page.screenshot(path=screenshot.with_suffix('.mobile.png'), full_page=True)
                page.set_viewport_size({'width': 1280, 'height': 850})
            # Exercise a pending approval without granting a real peer access.
            page.route('**/api/requests?state=pending', lambda route: route.fulfill(json={'requests': [{
                'device_name': '작업실 NAS', 'path': '문서/보고서.pdf', 'folder_id': fid,
                'id': 'test', 'created_at': 1700000000000,
            }]}))
            for theme in ('dark', 'light'):
                page.emulate_media(color_scheme=theme)
                for link in page.locator('nav a').all():
                    link.click()
                    expect(page.locator('h1')).to_have_text(link.inner_text())
                    view = link.get_attribute('href')[1:]
                    if view == 'sharing':
                        expect(button('승인')).to_have_css('color', 'rgb(255, 255, 255)')
                    if view == 'activity':
                        expect(page.locator('#events')).to_contain_text('파일 추가')
                        expect(page.locator('#events')).not_to_contain_text('local_file_added')
                    if screenshot:
                        page.screenshot(path=screenshot.with_suffix(f'.{view}.{theme}.png'), full_page=True)
            page.unroute('**/api/requests?state=pending')
            for width in (320, 768, 1280):
                page.set_viewport_size({'width': width, 'height': 850})
                for link in page.locator('nav a').all():
                    link.click()
                    expect(page.locator('h1')).to_have_text(link.inner_text())
                    if page.evaluate('document.documentElement.scrollWidth') > width:
                        raise AssertionError(f'overflow: {link.inner_text()} at {width}px')
            page.locator('nav a').first.click()
            menu = page.locator('#folders summary').first
            menu.click()
            page.locator('#folders .metadata .mono').click(click_count=3)
            expect(page.locator('#folders .metadata')).to_be_visible()
            assert fid in page.evaluate('window.getSelection().toString()')
            page.keyboard.press('Escape')
            expect(menu).to_be_focused()
            expect(button('청크 정리')).to_be_hidden()
            # Never touch the host clipboard or create real invitation secrets.
            toast = page.locator("#toast")
            for mode in ("success", "denied", "missing"):
                link = f"tide://invite/test-{mode}"
                page.route("**/folders/*/invite", lambda route: route.fulfill(
                    json={"link": link, "one_time": True}), times=1)
                page.evaluate("""mode => {
                    window.copyAttempt = null;
                    Object.defineProperty(navigator, 'clipboard', {
                        configurable: true,
                        value: mode === 'missing' ? undefined : {
                            async writeText(text) {
                                window.copyAttempt = text;
                                if (mode === 'denied') throw new DOMException('Denied', 'NotAllowedError');
                            }
                        }
                    });
                }""", mode)
                folder_action("초대 링크")
                expect(toast).to_contain_text(link)
                expect(toast).to_be_visible()
                if page.evaluate("window.copyAttempt") != (None if mode == "missing" else link):
                    raise AssertionError(f"unexpected clipboard write: {mode}")
                if mode == "success":
                    expect(toast).to_contain_text("클립보드에 복사했습니다")
                else:
                    expect(toast).not_to_contain_text("복사했습니다")
                    expect(toast).to_contain_text("직접 복사하세요")
                    expect(toast).to_have_css("pointer-events", "auto")
            page.evaluate("delete navigator.clipboard; delete window.copyAttempt")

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
            expect(rows.get_by_role("button", name="동기화 제외")).to_have_count(0)
            page.locator("#showDeleted").uncheck()
            rows.filter(has_text=note.name).get_by_role("button", name="이력").click()
            page.once("dialog", lambda d: d.accept())
            button("이 버전으로 복원").first.click()
            wait_for(lambda: note.read_bytes() == b"before", 5)

            folder_action("청크 정리")
            expect(toast).to_contain_text("정리할 청크가 없습니다")
            orphan = root / "ui" / "folders" / fid / "chunks" / "ab" / ("ab" * 32)
            orphan.parent.mkdir(exist_ok=True)
            orphan.write_bytes(b"orphan")
            os.utime(orphan, (1, 1))
            page.once("dialog", lambda d: d.dismiss())
            folder_action("청크 정리")
            expect(toast).to_contain_text("청크 정리를 취소했습니다")
            if not orphan.exists():
                raise AssertionError("dismissed cleanup removed the chunk")
            page.once("dialog", lambda d: d.accept())
            folder_action("청크 정리")
            expect(toast).to_contain_text("청크 1개를 정리해")
            if orphan.exists():
                raise AssertionError("approved cleanup left the orphan behind")

            # One new file, one new chunk. Damage only the disposable cache.
            chunks = orphan.parents[1]
            existing = set(chunks.glob("*/*"))
            special = folder / "a[1].txt"
            special.write_bytes(b"unique original")
            server(f"folders/{fid}/rescan", {})
            chunk, = set(chunks.glob("*/*")) - existing
            chunk.unlink()
            report = page.locator(".integrity-result")
            menu.click()
            progress = button('무결성 검사').evaluate('''el => {
                el.click();
                return document.querySelector('.integrity-result').textContent;
            }''')
            assert '무결성 검사 중' in progress, progress
            expect(report).to_contain_text("복구 완료")
            expect(report).to_contain_text(special.name)
            if screenshot:
                button("처음부터 새로고침").click()
                button("다음").click()
                expect(rows.filter(has_text=special.name)).to_be_visible()
                expect(toast).to_be_hidden(timeout=7000)
                assert page.evaluate('scrollY > 0 && document.querySelector("header").getBoundingClientRect().top === 0')
                page.evaluate('window.scrollTo(0, 0)')
                page.screenshot(path=screenshot, full_page=True)
                print(f"Dashboard screenshot: {screenshot}")
            if not chunk.exists() or special.read_bytes() != b"unique original":
                raise AssertionError("integrity check did not restore the cache safely")
            folder_action("무결성 검사")
            expect(report).to_contain_text("이상 없음")

            # Excluding one literal filename must not narrow all-sync to this page.
            sibling = folder / "a1.txt"
            sibling.write_bytes(b"other")
            server(f"folders/{fid}/rescan", {})
            button("처음부터 새로고침").click()
            button("다음").click()
            rows.filter(has_text=special.name).get_by_role("button", name="동기화 제외").click()
            resume = button(f"다시 받기: {special.name}")
            expect(resume).to_be_visible()
            current = server()["folders"][0]
            if current["selected_subpaths"] or current["files"] != 53 or not special.exists():
                raise AssertionError(f"unexpected selection: {current}")
            button("다음").click()
            expect(rows.filter(has_text=special.name)).to_have_count(0)
            expect(rows.filter(has_text=sibling.name)).to_be_visible()
            resume.click()
            expect(page.locator("#selectionStatus")).to_contain_text("동기화 요청됨")
            expect(resume).to_have_count(0)
            if server()["folders"][0]["files"] != 54:
                raise AssertionError("excluded file did not return to index")

            # A known path outside an existing allowlist can be requested without
            # discarding previous selections or unrelated device rules.
            url = f"http://127.0.0.1:{server.port}/api/folders/{fid}/options"
            rules = {"selected_subpaths": [note.name], "excludes": ["*.bak", "!/keep.bak"]}
            expect(page.request.put(url, data=rules)).to_be_ok()
            button("처음부터 새로고침").click()
            expect(rows).to_have_count(1)
            path = page.get_by_label("받을 파일의 상대 경로")
            path.fill("../outside")
            button("파일 받기").click()
            expect(page.locator("#selectionStatus")).to_contain_text("상대 경로")
            expect(page.locator('#selectionStatus')).to_have_css('color', 'rgb(174, 52, 44)')
            path.fill(special.name)
            button("파일 받기").click()
            expect(rows).to_have_count(2)
            current = server()["folders"][0]
            if (current["selected_subpaths"] != [note.name, special.name]
                    or current["excludes"] != rules["excludes"]):
                raise AssertionError(f"unrelated rules changed: {current}")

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
            folder_action("제거")
            if len(prompts) != 1 or "Jun's" not in prompts[0] or not server()["folders"]:
                raise AssertionError("expected a cancellable removal with the full name")
            if errors:
                raise AssertionError(errors)
            browser.close()
            print("Dashboard OK: pages, deleted filter, restore, cleanup, integrity, "
                  "selective sync, cancellation, invite clipboard and manual copy, 3 widths")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/tide"))
    parser.add_argument("--chromium", help="optional path to an installed Chromium executable")
    parser.add_argument("--screenshot", type=Path, help="save full dashboard screenshot to PATH", metavar="PATH")
    options = parser.parse_args()
    check(options.binary, options.chromium, options.screenshot)
