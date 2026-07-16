"""Capture a verified localhost UI screenshot through the Chrome DevTools protocol."""

from __future__ import annotations

import argparse
import base64
import json
import time
import urllib.request
from pathlib import Path
from typing import Any

from websockets.sync.client import connect


def command(socket: Any, sequence: int, method: str, params: dict[str, Any] | None = None) -> Any:
    socket.send(json.dumps({"id": sequence, "method": method, "params": params or {}}))
    while True:
        response = json.loads(socket.recv())
        if response.get("id") == sequence:
            if "error" in response:
                raise RuntimeError(response["error"])
            return response.get("result", {})


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("url")
    parser.add_argument("output", type=Path)
    parser.add_argument("--wait-text", required=True)
    parser.add_argument("--click-text", action="append", default=[])
    parser.add_argument("--port", type=int, default=9222)
    parser.add_argument("--width", type=int, default=1440)
    parser.add_argument("--height", type=int, default=1000)
    args = parser.parse_args()

    with urllib.request.urlopen(f"http://127.0.0.1:{args.port}/json", timeout=5) as response:
        targets = json.load(response)
    page = next(target for target in targets if target.get("type") == "page")

    with connect(page["webSocketDebuggerUrl"], max_size=20_000_000) as socket:
        sequence = 1
        command(
            socket,
            sequence,
            "Emulation.setDeviceMetricsOverride",
            {"width": args.width, "height": args.height, "deviceScaleFactor": 1, "mobile": False},
        )
        sequence += 1
        command(socket, sequence, "Page.enable")
        sequence += 1
        command(socket, sequence, "Runtime.enable")
        sequence += 1
        command(socket, sequence, "Page.navigate", {"url": args.url})

        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            sequence += 1
            result = command(
                socket,
                sequence,
                "Runtime.evaluate",
                {
                    "expression": f"document.body?.innerText.includes({json.dumps(args.wait_text)})",
                    "returnByValue": True,
                },
            )
            if result.get("result", {}).get("value") is True:
                break
            time.sleep(0.5)
        else:
            raise TimeoutError(f"Timed out waiting for visible text: {args.wait_text}")

        for click_text in args.click_text:
            click_deadline = time.monotonic() + 10
            while time.monotonic() < click_deadline:
                sequence += 1
                click_result = command(
                    socket,
                    sequence,
                    "Runtime.evaluate",
                    {
                        "expression": """
                            (() => {
                              const wanted = __WANTED__;
                              const element = [...document.querySelectorAll('button, a')]
                                .find(item => item.innerText?.trim().includes(wanted));
                              if (!element) return false;
                              element.click();
                              return true;
                            })()
                        """.replace("__WANTED__", json.dumps(click_text)),
                        "returnByValue": True,
                    },
                )
                if click_result.get("result", {}).get("value") is True:
                    break
                time.sleep(0.5)
            else:
                raise RuntimeError(f"Could not find clickable text: {click_text}")
            time.sleep(2)

        time.sleep(2)
        sequence += 1
        screenshot = command(
            socket,
            sequence,
            "Page.captureScreenshot",
            {"format": "png", "fromSurface": True, "captureBeyondViewport": False},
        )

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(base64.b64decode(screenshot["data"]))
    print(f"Captured {args.url} -> {args.output}")


if __name__ == "__main__":
    main()
