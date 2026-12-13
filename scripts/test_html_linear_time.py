#!/usr/bin/env python3
"""HTML stripping runs in linear time and gives the same text as before (4.0.3, SEC-002).

The former global regexes rescanned to the end of the text from every "<", "<!--", "<script" or whitespace
character that could not match, so a long run of them (from a fetched page or a caller's raw_text) took seconds
of CPU. 4.0.3 replaces them with linear helpers that must give exactly the former output:

- every helper-based function is compared with a reference built from the former regexes, on a fixed
  pseudo-random corpus of HTML fragments (both runtimes; the Worker through the esbuild bundle);
- each function handles 200,000-character pathological inputs in well under a second.

The Worker half needs node and worker/node_modules (npm ci) and skips without them, like the parity harness.
"""

from __future__ import annotations

import json
import random
import re
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.parity import harness  # noqa: E402
from yfmcp import validation  # noqa: E402
from yfmcp.parsing import html as ph  # noqa: E402

ATOMS = [
    "<", ">", " ", "\n", "\t", "<!--", "-->", "<!-->", "<script", "</script", "<SCRIPT", "</Script", "<scripts",
    "<style", "</style>", "<span", "</span>", "<b>", "<br", "<p>", "</div>", "<tr", "<h2>", "<ix:nonFraction",
    "onclick", " onload=", "on_x", "=", '"', "'", "a", "X", "1,234", "&amp;", "&#x2022;", "&nbsp;", " ",
    "ſcript", " ",
]


def corpus(count: int = 20_000, seed: int = 403) -> list[str]:
    rnd = random.Random(seed)
    return ["".join(rnd.choice(ATOMS) for _ in range(rnd.randint(1, 25))) for _ in range(count)]


PATHOLOGICAL = {
    "lt": "<" * 200_000,
    "spaces": "a" + " " * 200_000 + "b",
    "comment": "<!--" * 50_000,
    "script": "<script>" * 25_000,
    "style": "<style>" * 28_000,
    "span": "<span" * 40_000,
    "br": "<br" * 66_000,
    "decoded_lt": "&lt;" * 50_000,
}

# ── Python reference: the former regexes ─────────────────────────────────────

_R_INLINE = re.compile(r"</?(?:span|font|b|i|u|em|strong|a|sup|sub|small|ix:[a-z]+)\b[^>]*>", re.IGNORECASE)
_R_COMMENT = re.compile(r"<!--[\s\S]*?-->")
_R_SCRIPT = re.compile(r"<script\b[^>]*>[\s\S]*?</script[^>]*>", re.IGNORECASE)
_R_STYLE = re.compile(r"<style\b[^>]*>[\s\S]*?</style[^>]*>", re.IGNORECASE)
_R_HANDLER = re.compile(r"\s+on[a-z]+\s*=\s*(\"[^\"]*\"|'[^']*'|[^\s>]+)", re.IGNORECASE)
_R_BLOCK_CLOSE = re.compile(r"<(?:br|/p|/div|/li|/tr|/h[1-6]|/section)\b[^>]*>", re.IGNORECASE)
_R_BLOCK_OPEN = re.compile(r"<(?:p|div|li|tr|h[1-6]|section)\b[^>]*>", re.IGNORECASE)


def ref_strip_html_tags(text: str) -> str:
    import html as html_module
    text = re.sub(r"<[^>]+>", " ", _R_INLINE.sub("", text))
    return re.sub(r"\s+", " ", html_module.unescape(text)).strip()


def _ref_sanitize(text: str) -> str:
    return _R_HANDLER.sub(" ", _R_STYLE.sub(" ", _R_SCRIPT.sub(" ", _R_COMMENT.sub(" ", text))))


def ref_strip_html_blocks(text: str) -> str:
    import html as html_module
    text = _R_BLOCK_OPEN.sub("\n", _R_BLOCK_CLOSE.sub("\n", _ref_sanitize(text)))
    text = re.sub(r"<[^>]+>", " ", _R_INLINE.sub("", text))
    text = html_module.unescape(re.sub(r"&nbsp;", " ", text, flags=re.IGNORECASE))
    lines = [re.sub(r"[ \t\xa0]+", " ", line).strip() for line in text.split("\n")]
    return "\n".join(line for line in lines if line)


def ref_worker_strip_html_tags(text: str) -> str:
    return ref_strip_html_tags(_ref_sanitize(text))


def ref_sanitize_sec_html(text: str) -> str:
    text = re.sub(r"<script[^>]*>.*?</script[^>]*>", "", text, flags=re.DOTALL | re.IGNORECASE)
    text = re.sub(r"<style[^>]*>.*?</style[^>]*>", "", text, flags=re.DOTALL | re.IGNORECASE)
    return re.sub(r"\s+on\w+\s*=\s*(?:\"[^\"]*\"|'[^']*'|[^\s>]+)", "", text, flags=re.IGNORECASE)


PYTHON_PAIRS = [
    ("_strip_html_tags", ph._strip_html_tags, ref_strip_html_tags),
    ("_strip_html_blocks", ph._strip_html_blocks, ref_strip_html_blocks),
    ("_worker_strip_html_tags", ph._worker_strip_html_tags, ref_worker_strip_html_tags),
    ("_sanitize_sec_html", validation._sanitize_sec_html, ref_sanitize_sec_html),
]


class TestPythonHtmlLinearTime(unittest.TestCase):
    def test_same_output_as_the_former_regexes(self) -> None:
        for text in corpus():
            for name, new, ref in PYTHON_PAIRS:
                self.assertEqual(new(text), ref(text), f"{name}({text!r})")

    def test_pathological_inputs_are_fast(self) -> None:
        for label, text in PATHOLOGICAL.items():
            for name, new, _ in PYTHON_PAIRS:
                started = time.perf_counter()
                new(text)
                self.assertLess(time.perf_counter() - started, 1.0, f"{name} on {label}")


# ── Worker: the same corpus against the former regexes, in Node ──────────────

_WORKER_HARNESS = r"""
const mod = await import(process.argv[2]);
const h = mod.clientsHtml;
const { corpus, pathological } = JSON.parse(await (await import("node:fs/promises")).readFile(process.argv[3], "utf8"));
const sanitize = (s) => s
  .replace(/<!--[\s\S]*?-->/g, " ")
  .replace(/<script\b[^>]*>[\s\S]*?<\/script[^>]*>/gi, " ")
  .replace(/<style\b[^>]*>[\s\S]*?<\/style[^>]*>/gi, " ")
  .replace(/\s+on[a-z]+\s*=\s*("[^"]*"|'[^']*'|[^\s>]+)/gi, " ");
const blocks = (s) => s
  .replace(/<(?:br|\/p|\/div|\/li|\/tr|\/h[1-6]|\/section)\b[^>]*>/gi, "\n")
  .replace(/<(?:p|div|li|tr|h[1-6]|section)\b[^>]*>/gi, "\n");
const inline = /<\/?(?:span|font|b|i|u|em|strong|a|sup|sub|small|ix:[a-z]+)\b[^>]*>/gi;
const ref = {
  sanitizeFilingHtml: sanitize,
  stripHtmlTags: (s) => h.decodeHtmlEntities(sanitize(s).replace(inline, "").replace(/<[^>]+>/g, " "))
    .replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").trim(),
  _stripHtmlTagsIdx: (s) => h.decodeHtmlEntities(blocks(sanitize(s)).replace(inline, "").replace(/<[^>]+>/g, " "))
    .split("\n").map((line) => line.replace(/[ \t ]+/g, " ").trim()).filter(Boolean).join("\n"),
};
const mismatches = [];
for (const text of corpus) {
  for (const name of Object.keys(ref)) {
    const a = h[name](text), b = ref[name](text);
    if (a !== b && mismatches.length < 5) mismatches.push({ name, text, got: a, want: b });
  }
}
const timings = {};
for (const [label, text] of Object.entries(pathological)) {
  for (const name of ["sanitizeFilingHtml", "stripHtmlTags", "_stripHtmlTagsIdx", "htmlToReadableText"]) {
    const t0 = performance.now();
    h[name](text);
    timings[`${name} on ${label}`] = performance.now() - t0;
  }
}
console.log(JSON.stringify({ mismatches, timings }));
"""


@unittest.skipIf(harness.node_binary() is None, "node and worker/node_modules (npm ci) are required")
class TestWorkerHtmlLinearTime(unittest.TestCase):
    r: dict

    @classmethod
    def setUpClass(cls) -> None:
        with tempfile.TemporaryDirectory(prefix="html-linear-") as tmp:
            script = Path(tmp) / "harness.mjs"
            script.write_text(_WORKER_HARNESS, encoding="utf-8")
            data = Path(tmp) / "data.json"
            data.write_text(json.dumps({"corpus": corpus(), "pathological": PATHOLOGICAL}), encoding="utf-8")
            result = subprocess.run(
                [harness.node_binary(), str(script), harness._bundle().as_uri(), str(data)],
                cwd=harness.WORKER, check=True, capture_output=True, text=True, timeout=300,
            )
        cls.r = json.loads(result.stdout.strip().splitlines()[-1])

    def test_same_output_as_the_former_regexes(self) -> None:
        self.assertEqual(self.r["mismatches"], [])

    def test_pathological_inputs_are_fast(self) -> None:
        slow = {name: round(ms) for name, ms in self.r["timings"].items() if ms >= 1000}
        self.assertEqual(slow, {})


if __name__ == "__main__":
    unittest.main()
