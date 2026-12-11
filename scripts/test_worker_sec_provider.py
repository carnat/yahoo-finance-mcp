#!/usr/bin/env python3
"""Static guards for Worker official SEC structured-facts routing."""

from __future__ import annotations

import asyncio
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, patch


ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT / "scripts"))
from source_text import WORKER, definition_source, module_defining, worker_runtime_source  # noqa: E402

ESBUILD = ROOT / "worker" / "node_modules" / ".bin" / "esbuild"


class TestWorkerSecProvider(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        # Every Worker runtime module (scripts/source_text.py), wherever the code lives.
        cls.tools = worker_runtime_source()
        cls.worker = worker_runtime_source()

    def test_structured_extractors_route_to_worker_local_sec_extractors(self) -> None:
        self.assertIn("data.sec.gov", self.worker)
        self.assertIn("companyfacts", self.worker)
        self.assertNotIn("STRUCTURED_FACT_PROVIDER", self.tools)
        self.assertNotIn("callStructuredFactsProvider", self.tools)
        expected_routes = {
            "extract_geographic_revenue": "extractGeographicRevenue(",
            "extract_segment_revenue": "extractSegmentRevenue(",
            "extract_total_revenue": "extractTotalRevenue(",
            "extract_revenue_exposure": "extractRevenueExposure(",
            "extract_china_exposure": "extractChinaExposure(",
            "extract_exposure": "extractExposure(",
        }
        for tool, target in expected_routes.items():
            self.assertRegex(self.tools, rf'\["{tool}", (?:async )?\(args\) =>[\s\S]*?{re.escape(target)}')

    def test_public_diagnostics_do_not_expose_provider_configuration(self) -> None:
        for field in (
            "structuredFactProviderConfigured",
            "structuredFactProviderHealth",
            "structuredFactProviderLastSmokeStatus",
            "structuredFactProviderLastErrorCode",
        ):
            self.assertNotIn(field, self.tools)

    def test_no_external_python_service_dependency(self) -> None:
        self.assertNotIn("EDGAR_FACTS_URL", self.tools)
        self.assertNotIn("/sec/facts/exposure", self.tools)

    def test_public_tools_do_not_route_through_sidecar_style_gate(self) -> None:
        dispatch = re.search(
            r'\["extract_geographic_revenue",[\s\S]*?\["extract_risk_factor_mentions",',
            self.tools,
        )
        self.assertIsNotNone(dispatch)
        self.assertNotIn("callStructuredFactsProvider(name, args)", dispatch.group(0))

    def test_extract_exposure_uses_shared_revenue_exposure_path(self) -> None:
        match = re.search(
            r"export async function extractExposure\([\s\S]*?// 2\. Operational/entity scan",
            self.worker,
        )
        self.assertIsNotNone(match)
        section = match.group(0)
        self.assertIn("extractRevenueExposure(ticker, topic", section)
        self.assertNotIn("extractGeographicRevenue(ticker, regionLabel", section)

    def test_extract_exposure_ignores_empty_risk_evidence(self) -> None:
        match = re.search(
            r"// --- Process risk factor exposure ---[\s\S]*?// --- Determine overallStatus ---",
            self.worker,
        )
        self.assertIsNotNone(match)
        section = match.group(0)
        self.assertIn(".filter((m) => m.excerpt.length > 0)", section)

    def test_compact_geo_extraction_does_not_build_full_filing_index(self) -> None:
        match = re.search(
            r"export async function extractGeographicRevenue\([\s\S]*?return JSON\.stringify\(out\);",
            self.worker,
        )
        self.assertIsNotNone(match)
        section = match.group(0)
        self.assertIn('const needsIndex = detail === "raw"', section)
        self.assertIn("needsIndex ? parseObjectJson(await getSecFilingIndex", section)

    def test_sec_text_search_reads_cached_display_text(self) -> None:
        match = re.search(
            r"export async function searchFilingText\([\s\S]*?\n\}\n",
            self.worker,
        )
        self.assertIsNotNone(match)
        section = match.group(0)
        # Each document is projected to display text once per isolate and
        # searched there, never as raw HTML.
        self.assertIn("await projectedFilingDocument(target.url)", section)
        self.assertIn("searchDocument(searchDoc, spec)", section)
        self.assertNotIn("html.toLowerCase()", section)
        self.assertIn("filingTextProjections.set(url, entry, FILING_TEXT_TTL_MS)", self.worker)
        search = (ROOT / "worker" / "src" / "filing-search.ts").read_text(encoding="utf-8")
        self.assertIn('"ix:header"', search)
        self.assertIn("display\\s*:\\s*none", search)

    def test_geo_fallback_avoids_full_document_strip(self) -> None:
        self.assertIn("function filingHasRelevantGeoText", self.worker)
        self.assertNotIn("stripHtmlTags(htmlText).toLowerCase()", self.worker)

    def test_geo_html_fallback_uses_region_aliases_and_truncation_status(self) -> None:
        self.assertIn("function geoRegionAliases", self.worker)
        self.assertIn('"greater china"', self.worker)
        self.assertIn('"hong kong"', self.worker)
        self.assertIn('"taiwan"', self.worker)
        self.assertIn("textContainsGeoRegion(tableHtml, region)", self.worker)
        self.assertIn("rowMatchesGeoRegion(rows[i], region)", self.worker)
        self.assertIn("geoRegionAliases(region)", self.worker)
        self.assertIn('"FILING_READ_TRUNCATED"', self.worker)
        self.assertIn("filingReadTruncated", self.worker)
        self.assertIn("relevantGeoText || filingReadTruncated", self.worker)
        self.assertIn("notDisclosedBasis", self.worker)
        self.assertIn("scanCoverage", self.worker)
        self.assertIn("searchedTerms", self.worker)

    def test_geo_html_fallback_china_does_not_match_taiwan_row(self) -> None:
        node = os.environ.get("NODE_BINARY") or shutil.which("node")
        if node is None or not ESBUILD.exists():
            raise unittest.SkipTest("node and worker/node_modules (npm ci) are required")

        # Behaviour, not source slices: bundle the real exports from whichever Worker module defines them.
        exported = ("extractGeoRevenueFromHtml", "stripHtmlTags")
        entry_source = "".join(
            f"export {{ {name} }} from {json.dumps(module_defining(WORKER, name)[0].as_posix())};\n" for name in exported
        )
        fixture = r"""
const aaoiTable = `
  <p>The following tables set forth the Company's revenue and asset information by geographic region (in thousands):</p>
  <table>
    <tr><th></th><th>2025</th><th>2024</th><th>2023</th></tr>
    <tr><td>United States</td><td>$19,378</td><td>$10,921</td><td>$30,798</td></tr>
    <tr><td>Taiwan</td><td>174,197</td><td>126,639</td><td>143,528</td></tr>
    <tr><td>China</td><td>262,140</td><td>111,805</td><td>43,320</td></tr>
    <tr><td>Total revenues</td><td>$455,715</td><td>$249,365</td><td>$217,646</td></tr>
  </table>
`;
const china = extractGeoRevenueFromHtml(aaoiTable, "China");
if (!china) throw new Error("China fixture returned null");
if (china.usd !== 262140000) throw new Error(`China fixture picked ${china.usd}`);
if (china.sourceRows[0][0] !== "China") throw new Error(`China fixture row was ${china.sourceRows[0][0]}`);
if (china.denominator !== 455715000) throw new Error(`China denominator was ${china.denominator}`);
if (Math.round(china.pct * 10000) / 100 !== 57.52) throw new Error(`China pct was ${china.pct}`);
const taiwan = extractGeoRevenueFromHtml(aaoiTable, "Taiwan");
if (!taiwan) throw new Error("Taiwan fixture returned null");
if (taiwan.usd !== 174197000) throw new Error(`Taiwan fixture picked ${taiwan.usd}`);
if (taiwan.sourceRows[0][0] !== "Taiwan") throw new Error(`Taiwan fixture row was ${taiwan.sourceRows[0][0]}`);
// Inline tags join without a break (ASTS 10-Q headings, 2.4.5); whitespace and block tags still separate.
const heading = stripHtmlTags('<p><span style="a">PART I - FINANC</span><span style="b">IAL INFORMATION</span></p><td>Net</td><td>31.5</td> <b>Item</b> <i>2</i>');
if (heading !== "PART I - FINANCIAL INFORMATION Net 31.5 Item 2") throw new Error(`stripHtmlTags gave ${heading}`);
"""
        with tempfile.TemporaryDirectory(prefix="geo-html-fallback-") as tmp:
            tmp_dir = pathlib.Path(tmp)
            entry = tmp_dir / "entry.ts"
            entry.write_text(entry_source, encoding="utf-8")
            bundle = tmp_dir / "bundle.mjs"
            subprocess.run(
                [str(ESBUILD), str(entry), "--bundle", "--format=esm", "--platform=neutral", "--main-fields=module,main",
                 "--external:node:async_hooks", f"--outfile={bundle}", "--log-level=error"],
                cwd=ROOT / "worker", check=True, capture_output=True, text=True, timeout=120,
            )
            script = tmp_dir / "run.mjs"
            script.write_text(
                f"import {{ {', '.join(exported)} }} from {json.dumps(bundle.as_uri())};\n{fixture}", encoding="utf-8"
            )
            proc = subprocess.run([node, str(script)], text=True, capture_output=True, cwd=ROOT, timeout=60)
            self.assertEqual(proc.returncode, 0, proc.stderr or proc.stdout)

    def test_ownership_holder_schema_advertises_supported_types(self) -> None:
        self.assertIn("export const SUPPORTED_HOLDER_TYPES", self.worker)
        self.assertIn("supportedHolderTypes: SUPPORTED_HOLDER_TYPES", self.worker)
        self.assertIn('"INPUT_VALIDATION_ERROR"', self.worker)
        match = re.search(
            r'name: "get_ownership_holders"[\s\S]*?required: \["ticker", "holder_type"\]',
            self.tools,
        )
        self.assertIsNotNone(match)
        schema = match.group(0)
        self.assertIn("enum: SUPPORTED_HOLDER_TYPES", schema)
        for holder_type in (
            "major_holders",
            "institutional_holders",
            "mutualfund_holders",
            "insider_transactions",
            "insider_purchases",
            "insider_roster_holders",
        ):
            self.assertIn(holder_type, schema)

    def test_sec_filing_outline_uses_index_fallback_and_explicit_empty_status(self) -> None:
        self.assertIn("function secIndexOutlinePayload", self.tools)
        self.assertIn('"OUTLINE_NOT_PARSED"', self.tools)
        self.assertIn('"TABLES_FOUND_OUTLINE_EMPTY"', self.tools)
        dispatch = re.search(
            r'\["get_sec_filing_outline",[\s\S]*?\["get_sec_filing_section",',
            self.tools,
        )
        self.assertIsNotNone(dispatch)
        section = dispatch.group(0)
        self.assertIn("getSecFilingIndex(", section)
        self.assertIn("secIndexOutlinePayload(idx)", section)
        self.assertIn("getFilingOutline(", section)
        self.assertIn('"OUTLINE_NOT_PARSED"', self.worker)
        self.assertIn('"TABLES_FOUND_OUTLINE_EMPTY"', self.worker)

    def test_analyst_recommendation_schema_advertises_supported_types(self) -> None:
        self.assertIn("export const SUPPORTED_RECOMMENDATION_TYPES", self.worker)
        self.assertIn("supportedRecommendationTypes: SUPPORTED_RECOMMENDATION_TYPES", self.worker)
        match = re.search(
            r'name: "get_analyst_recommendations"[\s\S]*?required: \["ticker", "recommendation_type"\]',
            self.tools,
        )
        self.assertIsNotNone(match)
        schema = match.group(0)
        self.assertIn("enum: SUPPORTED_RECOMMENDATION_TYPES", schema)
        self.assertIn("recommendations", schema)
        self.assertIn("upgrades_downgrades", schema)

    def test_sec_exhibit_content_accepts_listed_document_references(self) -> None:
        self.assertIn("function normalizeEdgarDocumentRef", self.worker)
        self.assertIn("function edgarDocumentUrlFromIndexUrl", self.worker)
        self.assertIn("documentUrl,", self.worker)
        match = re.search(
            r"export async function getSecFilingExhibitContent\([\s\S]*?const cleanText = htmlToReadableText\(html\);",
            self.worker,
        )
        self.assertIsNotNone(match)
        section = match.group(0)
        self.assertIn("edgarDocumentUrlFromRef(cik, accessionNumber, fileName)", section)
        self.assertIn("edgarReadExhibitIndex(edgarIndexUrl)", section)
        self.assertIn("matched.documentUrl", section)

    def test_risk_factor_mentions_use_search_context_text(self) -> None:
        match = re.search(
            r"export async function extractRiskFactorMentions\([\s\S]*?return JSON\.stringify\(out\);",
            self.worker,
        )
        self.assertIsNotNone(match)
        section = match.group(0)
        self.assertIn("item.contextText ?? item.context ?? item.excerpt", section)
        self.assertIn("rowTerm.toLowerCase()", section)
        self.assertIn("readableExposureExcerpt", section)
        self.assertIn("rejectedNoiseCount", section)
        self.assertIn('"FOUND_NO_EXCERPT"', section)
        self.assertIn('"EXCERPT_NOT_AVAILABLE"', section)

    def test_sec_fact_raw_xbrl_concepts_route_to_structured_facts(self) -> None:
        self.assertIn("const SEC_XBRL_CONCEPT_ALIASES", self.tools)
        self.assertIn("cashandcashequivalentsatcarryingvalue", self.tools)
        self.assertIn('"UNSUPPORTED_XBRL_CONCEPT"', self.tools)
        self.assertIn("mappedSecFactType(requestedFactName)", self.tools)
        dispatch = re.search(
            r'\["extract_sec_filing_fact",[\s\S]*?\["list_sec_company_filings",',
            self.tools,
        )
        self.assertIsNotNone(dispatch)
        section = dispatch.group(0)
        self.assertIn("mappedFact != null", section)
        self.assertIn("status,", section)
        self.assertIn("isDecisionGradeXbrlFact(parsed, decisionEvidence, status)", section)
        self.assertIn("decisionGrade,", section)
        self.assertIn('"SEC_FACT_NOT_AVAILABLE"', self.worker)
        self.assertIn('"NO_COMPANYCONCEPT_FACT_FOR_FORM"', self.worker)

    def test_python_sec_fact_decision_grade_requires_resolved_xbrl_evidence(self) -> None:
        import server
        from yfmcp.tools import exposure as exposure_tools
        from yfmcp.tools import sec as sec_tools

        resolved = {
            "ticker": "TEST",
            "value": 1000,
            "status": "FOUND",
            "extractionMethod": "XBRL",
            "accessionNumber": "0000000000-26-000001",
            "filingType": "10-K",
            "filingDate": "2026-02-01",
            "documentUrl": "https://www.sec.gov/Archives/example.htm",
            "indexUrl": "https://www.sec.gov/Archives/example-index.htm",
            "xbrlContext": {
                "concept": "RevenueFromContractWithCustomerExcludingAssessedTax",
                "taxonomy": "us-gaap",
                "periodStart": "2025-01-01",
                "periodEnd": "2025-12-31",
                "fiscalYear": "2025",
                "fiscalPeriod": "FY",
            },
        }
        with patch.object(sec_tools, "get_filing_data", AsyncMock(return_value=json.dumps(resolved))):
            result = json.loads(asyncio.run(server.extract_sec_filing_fact(
                ticker="TEST",
                fact_type=server.FilingFactType.total_revenue,
            )))
        self.assertIs(result["decisionGrade"], True)
        self.assertEqual(result["sourceEvidence"]["concept"], resolved["xbrlContext"]["concept"])
        self.assertEqual(result["evidence"], result["sourceEvidence"])
        with patch.object(exposure_tools, "get_filing_data", AsyncMock(return_value=json.dumps(resolved))):
            specialized = json.loads(asyncio.run(server.extract_total_revenue(ticker="TEST")))
        self.assertEqual(specialized["value"], result["value"])
        self.assertIs(specialized["decisionGrade"], True)
        self.assertEqual(specialized["sourceEvidence"], result["sourceEvidence"])
        self.assertEqual(specialized["evidence"], specialized["sourceEvidence"])

        unresolved = dict(resolved)
        unresolved["xbrlContext"] = None
        with patch.object(sec_tools, "get_filing_data", AsyncMock(return_value=json.dumps(unresolved))):
            result = json.loads(asyncio.run(server.extract_sec_filing_fact(
                ticker="TEST",
                fact_type=server.FilingFactType.total_revenue,
            )))
        self.assertIs(result["decisionGrade"], False)
        self.assertIsNone(result["sourceEvidence"])

    def test_worker_total_revenue_uses_canonical_xbrl_decision_gate(self) -> None:
        match = re.search(
            r"export async function extractTotalRevenue\([\s\S]*?\n}\n",
            self.worker,
        )
        self.assertIsNotNone(match)
        section = match.group(0)
        self.assertIn("xbrlSourceEvidence(payload)", section)
        self.assertIn("isDecisionGradeXbrlFact(payload, sourceEvidence, status)", section)
        self.assertIn("decisionGrade,", section)
        self.assertIn("evidence: decisionGrade ? sourceEvidence : filingEvidence", section)

    def test_phase3_sec_evidence_contracts_are_wired_in_worker(self) -> None:
        self.assertIn('"SECTION_STRUCTURE_NOT_RESOLVED"', self.worker)
        # Bold headings: the style value is matched per quote character so
        # font names quoted inside it (font-family:'Helvetica') do not end it.
        self.assertIn('"[^"]*font-weight\\\\s*:\\\\s*(?:bold|[6-9]00)[^"]*"', self.worker)
        self.assertIn("parseFilingTableRows", self.worker)
        self.assertIn('"UNUSABLE_TABLE"', self.worker)
        self.assertIn('"LIST_USABLE_TABLES"', self.worker)
        # The URL is built by clients/endpoints.ts (3.0.4); scripts/test_endpoints.py pins its exact text.
        self.assertIn("secCompanyFactsUrl(cikPadded)", self.worker)
        self.assertNotIn("xbrl_available: false,\n    xbrl_facts: {},", self.worker)

        fact_dispatch = re.search(
            r'\["extract_sec_filing_fact",[\s\S]*?\["list_sec_company_filings",',
            self.tools,
        )
        self.assertIsNotNone(fact_dispatch)
        self.assertIn("evidence: decisionGrade ? sourceEvidence", fact_dispatch.group(0))

        transcript_dispatch = re.search(
            r'\["parse_public_transcript",[\s\S]*?\["get_earnings_call_transcript",',
            self.tools,
        )
        self.assertIsNotNone(transcript_dispatch)
        self.assertIn("args.raw_text", transcript_dispatch.group(0))

    def test_guidance_uses_resolved_exhibit_and_between_and_ranges(self) -> None:
        guidance = re.search(
            r"export async function extractGuidance\([\s\S]*?export async function extractManagementCommentary",
            self.worker,
        )
        self.assertIsNotNone(guidance)
        section = guidance.group(0)
        self.assertIn("await resolveEarningsContentSource(src)", section)
        self.assertIn("sourceType: content.sourceType", section)
        self.assertRegex(section, r"between[\s\S]+and")
        # An unreadable or unresolved release is reported as not read, never as undisclosed (2.5.2).
        self.assertIn('notRead("RELEASE_TEXT_NOT_AVAILABLE"', section)
        self.assertIn('notRead("RELEASE_NOT_RESOLVED"', section)

    def test_management_commentary_uses_topic_alias_families(self) -> None:
        self.assertIn("MANAGEMENT_COMMENTARY_TOPIC_ALIASES", self.worker)
        for term in ("outlook", "expects", "production", "manufacturing", "net sales", "artificial intelligence"):
            self.assertIn(term, self.worker)
        # Scoped to the alias table itself: other Worker modules have their own "revenue: [...]" lists.
        revenue_aliases = re.search(
            r"revenue: \[([^\]]+)\]", definition_source(WORKER, "MANAGEMENT_COMMENTARY_TOPIC_ALIASES")
        )
        self.assertIsNotNone(revenue_aliases)
        revenue_aliases_text = revenue_aliases.group(1)
        self.assertIn('"revenue growth"', revenue_aliases_text)
        self.assertIn('"sales growth"', revenue_aliases_text)
        self.assertNotIn('"growth"', revenue_aliases_text)
        self.assertNotIn('"demand"', revenue_aliases_text)
        self.assertIn("function isManagementCommentaryBoilerplate", self.worker)
        self.assertIn("emerging growth company", self.worker)
        match = re.search(
            r"function sentenceForTopic\([\s\S]*?return best \? \{ excerpt: best\.excerpt, matchedTerms: best\.matchedTerms \} : null;",
            self.worker,
        )
        self.assertIsNotNone(match)
        section = match.group(0)
        self.assertIn("managementCommentaryTerms(topic)", section)
        self.assertIn("isManagementCommentaryBoilerplate(sentence)", section)
        self.assertIn("commentaryTermMatches(sentence, term)", section)
        self.assertIn("matchedTerms", section)
        commentary = re.search(
            r"export async function extractManagementCommentary\([\s\S]*?return JSON\.stringify\(\{",
            self.worker,
        )
        self.assertIsNotNone(commentary)
        self.assertIn("matchedTerms: match.matchedTerms", commentary.group(0))

    def test_management_commentary_uses_resolved_earnings_exhibit(self) -> None:
        self.assertIn("function resolveEx991Url", self.worker)
        self.assertIn("function resolveEarningsContentSource", self.worker)
        helper = re.search(
            # 4.0.2 (F88): an unread exhibit index is flagged indexFailed, not read as "no EX-99.1".
            r"async function resolveEarningsContentSource\([\s\S]*?if \(ex991\.url\) return \{ url: ex991\.url, sourceType: \"sec_8k_ex991\" \};"
            r"\s*return ex991\.indexFailed \? \{ url: srcUrl, sourceType, indexFailed: true \} : \{ url: srcUrl, sourceType \};",
            self.worker,
        )
        self.assertIsNotNone(helper)
        section = helper.group(0)
        self.assertIn("resolveEx991UrlRead(cikInt, accessionNumber)", section)
        commentary = re.search(
            r"export async function extractManagementCommentary\([\s\S]*?return JSON\.stringify\(\{",
            self.worker,
        )
        self.assertIsNotNone(commentary)
        commentary_section = commentary.group(0)
        self.assertIn("await resolveEarningsContentSource(src)", commentary_section)
        self.assertIn("sourceType,", commentary_section)
        self.assertIn('sourceType.startsWith("sec_8k")', commentary_section)


if __name__ == "__main__":
    unittest.main(verbosity=2)
