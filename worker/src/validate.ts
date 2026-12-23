const TICKER_RE = /^[A-Z0-9.\-\^=]{1,20}$/;
// ASCII digits only (2.12.0 planner decision; Python's `\d` is to be narrowed to match).
const ACCESSION_RE = /^[0-9]{10}-[0-9]{2}-[0-9]{6}$/;

// A US class share typed with a dot or slash ("BRK.B", "brk/b"): Yahoo and SEC list it with a hyphen ("BRK-B"),
// and the dotted form came back as an empty success (4.2.1, upstream b9c1765). Only a lone trailing A or B class
// letter is rewritten; exchange suffixes such as .TO, .L, .HK, .T and .AX are left as they are.
const CLASS_SHARE_RE = /^\s*([A-Za-z]{1,6})[./]([AaBb])\s*$/;

/** "BRK.B" / "BRK/B" -> "BRK-B"; any other value is returned unchanged. Mirrors Python `normalize_class_share_ticker`. */
export function normalizeClassShareTicker(ticker: string): string {
  const match = CLASS_SHARE_RE.exec(ticker);
  return match ? `${match[1].toUpperCase()}-${match[2].toUpperCase()}` : ticker;
}

export function validateTicker(ticker: string): string | null {
  const t = ticker.trim().toUpperCase();
  if (!TICKER_RE.test(t)) {
    return `Invalid ticker symbol: '${ticker}'. Must be 1-20 characters: uppercase letters, digits, or . - ^ =`;
  }
  return null;
}

/** Mirrors Python yfmcp/validation.py `_validate_accession`, message included (ASCII digits only). */
export function validateAccession(acc: string): string | null {
  if (!ACCESSION_RE.test(acc.trim())) {
    return `Invalid accession number: '${acc}'. Expected format: XXXXXXXXXX-YY-ZZZZZZ.`;
  }
  return null;
}
