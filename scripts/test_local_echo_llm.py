#!/usr/bin/env python3
"""Tests for the labeled local echo model used by the quickstart."""
from __future__ import annotations

import json
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

from local_echo_llm import PREFIX, EchoHandler, last_user_text


class EchoModelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), EchoHandler)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()

    def _url(self, path: str) -> str:
        return f"http://127.0.0.1:{self.port}{path}"

    def test_health_labels_the_echo_model(self) -> None:
        with urllib.request.urlopen(self._url("/health"), timeout=2) as response:
            body = json.load(response)
        self.assertEqual(body["provider"], "local-echo")
        self.assertIn("not a real LLM", body["warning"])

    def test_chat_completions_echoes_and_labels(self) -> None:
        payload = json.dumps(
            {
                "model": "local-echo",
                "messages": [{"role": "user", "content": "hello from quickstart"}],
            }
        ).encode()
        request = urllib.request.Request(
            self._url("/v1/chat/completions"),
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=2) as response:
            self.assertEqual(response.headers.get("X-WAO-Local-Echo"), "1")
            body = json.load(response)
        answer = body["choices"][0]["message"]["content"]
        self.assertTrue(answer.startswith(PREFIX))
        self.assertIn("hello from quickstart", answer)
        self.assertIn("not a real LLM", answer)

    def test_unknown_path_fails_closed(self) -> None:
        with self.assertRaises(urllib.error.HTTPError) as raised:
            urllib.request.urlopen(self._url("/v1/embeddings"), timeout=2)
        self.assertEqual(raised.exception.code, 404)

    def test_last_user_text_reads_multipart_content(self) -> None:
        text = last_user_text(
            {
                "messages": [
                    {"role": "system", "content": "ignore"},
                    {
                        "role": "user",
                        "content": [{"type": "text", "text": "part-a"}, {"type": "text", "text": "part-b"}],
                    },
                ]
            }
        )
        self.assertEqual(text, "part-a\npart-b")


if __name__ == "__main__":
    unittest.main()
