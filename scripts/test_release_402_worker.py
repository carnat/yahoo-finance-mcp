#!/usr/bin/env python3
"""4.0.2 fixes that live only in the Worker.

F76: get_option_chain read the expirations lookup with JSON.parse, so a Yahoo 429
or 404 there came back as a parse error ("Unexpected token 'E'") with code
PROVIDER_ERROR. The text error is now passed on, and the envelope keeps its
RATE_LIMIT or TICKER_NOT_FOUND. Python reads yfinance's options list and never
had the parse step, so there is no Python side to compare.
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts.parity.cases_pricing_evidence_tools import YAHOO_AUTH_ROUTES  # noqa: E402
from scripts.parity.harness import Case, node_binary, run_worker  # noqa: E402

_OPT = "https://query2.finance.yahoo.com/v7/finance/options/OPTFAIL"
_CALL = ('m.response.setWorkerEnv({}); return (await m.tools.callToolResult("get_option_chain", '
         '{ticker: "OPTFAIL", expiration_date: "2026-12-18", option_type: "calls"})).value;')


def _case(name: str, status: int) -> Case:
    fail = {"status": status, "body": "{}"}
    # Yahoo GETs fall back from query2 to query1; both hosts answer the same failure.
    routes = {**YAHOO_AUTH_ROUTES, f"{_OPT}*": fail, f"{_OPT.replace('query2', 'query1')}*": fail}
    return Case(name=name, ids=["F76"], py=lambda: None, ts={"js": _CALL, "isolate": True}, routes=routes, expect=None)


@unittest.skipIf(node_binary() is None, "node and worker/node_modules (npm ci) are required")
class OptionChainExpirationsFailure(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.results = run_worker([_case("rate_limited", 429), _case("not_found", 404)])

    def _error(self, name: str) -> dict:
        result = self.results[name]
        self.assertTrue(result.get("ok"), result)
        value = result["value"]
        self.assertIs(value.get("ok"), False, value)
        return value["error"]

    def test_a_429_on_the_expirations_lookup_is_rate_limit(self) -> None:
        error = self._error("rate_limited")
        self.assertEqual(error["code"], "RATE_LIMIT")
        self.assertNotIn("Unexpected token", error["message"])
        self.assertNotIn("https://", error["message"])

    def test_a_404_on_the_expirations_lookup_is_ticker_not_found(self) -> None:
        error = self._error("not_found")
        self.assertEqual(error["code"], "TICKER_NOT_FOUND")
        self.assertNotIn("Unexpected token", error["message"])


if __name__ == "__main__":
    unittest.main()
