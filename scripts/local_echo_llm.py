#!/usr/bin/env python3
"""Clearly labeled local echo model for onboarding.

This is not a language model. It implements the OpenAI-compatible
POST /v1/chat/completions shape that Core already calls, and echoes the last
user message with a fixed prefix so a successful quickstart cannot be mistaken
for a real model answer.

It never reads API keys from disk and never forwards requests.
"""
from __future__ import annotations

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


PREFIX = "[local-echo] This is a local echo model, not a real LLM. You said: "


def last_user_text(payload: dict) -> str:
    messages = payload.get("messages") or []
    for message in reversed(messages):
        if not isinstance(message, dict):
            continue
        if message.get("role") != "user":
            continue
        content = message.get("content")
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            parts = []
            for part in content:
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    parts.append(part["text"])
            return "\n".join(parts)
    prompt = payload.get("prompt")
    return prompt if isinstance(prompt, str) else ""


class EchoHandler(BaseHTTPRequestHandler):
    server_version = "WildAgentOSLocalEcho/1.0"

    def log_message(self, format: str, *args) -> None:  # noqa: A003
        # Keep request logs free of Authorization headers.
        sys_stderr = __import__("sys").stderr
        sys_stderr.write("local-echo: " + (format % args) + "\n")

    def _send(self, status: int, body: dict) -> None:
        raw = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("X-WAO-Local-Echo", "1")
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:  # noqa: N802
        if self.path.split("?", 1)[0] in ("/health", "/"):
            self._send(
                200,
                {
                    "status": "ok",
                    "provider": "local-echo",
                    "warning": "local echo model, not a real LLM",
                },
            )
            return
        self._send(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]
        if path not in ("/v1/chat/completions", "/chat/completions", "/v1/responses"):
            self._send(404, {"error": "not found"})
            return
        length = int(self.headers.get("Content-Length") or "0")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            payload = json.loads(raw.decode("utf-8") or "{}")
        except json.JSONDecodeError:
            self._send(400, {"error": "invalid JSON"})
            return
        if not isinstance(payload, dict):
            self._send(400, {"error": "JSON object required"})
            return
        text = last_user_text(payload)
        model = payload.get("model") if isinstance(payload.get("model"), str) else "local-echo"
        answer = PREFIX + text
        if path == "/v1/responses":
            self._send(
                200,
                {
                    "id": "local-echo",
                    "object": "response",
                    "model": model,
                    "output": [
                        {
                            "type": "message",
                            "role": "assistant",
                            "content": [{"type": "output_text", "text": answer}],
                        }
                    ],
                    "usage": {
                        "input_tokens": 1,
                        "output_tokens": 1,
                        "total_tokens": 2,
                    },
                },
            )
            return
        self._send(
            200,
            {
                "id": "local-echo",
                "object": "chat.completion",
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": answer},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 1,
                    "completion_tokens": 1,
                    "total_tokens": 2,
                },
            },
        )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Local echo model for Wild AgentOS onboarding (not a real LLM)."
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()
    server = ThreadingHTTPServer((args.host, args.port), EchoHandler)
    print(
        f"local-echo: listening on http://{args.host}:{args.port} "
        "(not a real LLM)",
        flush=True,
    )
    server.serve_forever()


if __name__ == "__main__":
    main()
