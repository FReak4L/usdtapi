//! Tier-2 Aggregator: Zero-regex, zero-`scraper`, `O(N)` streaming HTML table scanner
//! for `https://www.tgju.org/crypto/exchanges/local/asset/usdt` (`<table id="assets1">`).
//!
//! Hardened in v0.2.0:
//! - Strips `<!-- ... -->` HTML comments in an `O(N)` pre-pass.
//! - ASCII case-insensitive tag/attribute matching with tag-name boundary checks (`<track>` != `<tr>`).
//! - Respects quoted attribute values (`title="a > b"`) so `>` inside attributes cannot break scanning.
//! - Verifies `id="assets1"` lives inside a `<table ...>` opening tag and tracks nested `<table>` depth.
//! - Matches `full-name` as a whitespace-delimited class token and decodes `&zwnj;` / `&#8204;` with `&amp;` last.

#[cfg(feature = "server")]
use std::time::Duration;

#[cfg(feature = "server")]
use reqwest::Client;

use crate::domain::{RawExchangeQuote, SourceId, SourceTier, parse_rial_str_to_toman};
use crate::jalali::{normalize_exchange_slug, parse_jalali_stamp, to_ascii_digits};
#[cfg(feature = "server")]
use crate::sources::{MAX_UPSTREAM_HTML_BYTES, SourceError, read_bounded_text};

pub const TGJU_USDT_URL: &str = "https://www.tgju.org/crypto/exchanges/local/asset/usdt";

/// Fetch and parse TGJU's Iranian USDT exchange table with a `2 MiB` bounded read.
#[cfg(feature = "server")]
pub async fn fetch_tgju_usdt(
    client: &Client,
    timeout: Duration,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let res = client
        .get(TGJU_USDT_URL)
        .timeout(timeout)
        .header("Accept", "text/html,application/xhtml+xml")
        .header("Accept-Language", "fa-IR,fa;q=0.9,en;q=0.8")
        .send()
        .await
        .map_err(|e| SourceError::Transport {
            source_id: SourceId::TgjuUsdt,
            message: e.to_string(),
        })?;

    let status = res.status().as_u16();
    if !res.status().is_success() {
        return Err(SourceError::HttpStatus {
            source_id: SourceId::TgjuUsdt,
            status,
        });
    }

    let html = read_bounded_text(res, SourceId::TgjuUsdt, MAX_UPSTREAM_HTML_BYTES).await?;
    let quotes = parse_tgju_usdt_html(&html);
    if quotes.is_empty() {
        return Err(SourceError::Empty {
            source_id: SourceId::TgjuUsdt,
        });
    }
    Ok(quotes)
}

/// Deterministic `O(N)` streaming scanner extracting rows from `<table id="assets1">`.
pub fn parse_tgju_usdt_html(html: &str) -> Vec<RawExchangeQuote> {
    let clean = strip_html_comments(html);
    let Some(table_slice) = extract_table_by_id(&clean, "assets1") else {
        return Vec::new();
    };

    let mut out = Vec::new();
    let mut cursor = 0usize;

    while let Some((row_slice, next_pos)) = next_tag_block(table_slice, cursor, "tr") {
        cursor = next_pos;
        let cells = collect_cells(row_slice);
        if cells.len() < 7 {
            continue;
        }

        let name = extract_full_name(cells[0]).unwrap_or_else(|| strip_html_tags(cells[0]));
        if name.is_empty() {
            continue;
        }
        let slug = normalize_exchange_slug(&name);
        if slug.is_empty() {
            continue;
        }

        let url = extract_local_href(cells[0]).map_or_else(
            || TGJU_USDT_URL.to_owned(),
            |h| format!("https://www.tgju.org/{h}"),
        );

        let ask_toman = parse_rial_str_to_toman(&strip_html_tags(cells[1])).unwrap_or(0);
        let bid_toman = parse_rial_str_to_toman(&strip_html_tags(cells[2])).unwrap_or(0);
        let change_24h_pct = extract_paren_pct(&strip_html_tags(cells[3]));
        let high_toman = parse_rial_str_to_toman(&strip_html_tags(cells[4]));
        let low_toman = parse_rial_str_to_toman(&strip_html_tags(cells[5]));
        let quoted_at_unix = parse_jalali_stamp(&strip_html_tags(cells[6]));

        out.push(RawExchangeQuote {
            slug,
            name,
            source: SourceId::TgjuUsdt,
            tier: SourceTier::Tier2Aggregator,
            ask_toman,
            bid_toman,
            high_toman,
            low_toman,
            change_24h_pct,
            quoted_at_unix,
            url,
        });
    }

    out
}

/// Remove `<!-- ... -->` HTML comments in a single `O(N)` pass.
fn strip_html_comments(html: &str) -> String {
    let mut out = String::with_capacity(html.len());
    let mut rest = html;
    while let Some(start) = rest.find("<!--") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 4..];
        if let Some(end) = after.find("-->") {
            rest = &after[end + 3..];
        } else {
            return out;
        }
    }
    out.push_str(rest);
    out
}

/// Find the closing `>` of an HTML tag starting at `tag_start`, respecting quoted attributes.
fn find_tag_end(src: &str, tag_start: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    let mut i = tag_start + 1;
    let mut quote: u8 = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if quote != 0 {
            if b == quote {
                quote = 0;
            }
        } else if b == b'"' || b == b'\'' {
            quote = b;
        } else if b == b'>' {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Check if `src[pos..]` starts with `<tag` (ASCII case-insensitive) followed by a valid boundary.
fn starts_with_open_tag(src: &str, pos: usize, tag: &str) -> bool {
    let bytes = src.as_bytes();
    let t = tag.as_bytes();
    if pos + 1 + t.len() > bytes.len() || bytes[pos] != b'<' {
        return false;
    }
    if !bytes[pos + 1..pos + 1 + t.len()].eq_ignore_ascii_case(t) {
        return false;
    }
    bytes
        .get(pos + 1 + t.len())
        .is_some_and(|&next| next.is_ascii_whitespace() || next == b'>' || next == b'/')
}

/// Check if `src[pos..]` starts with `</tag` (ASCII case-insensitive) followed by whitespace or `>`.
fn starts_with_close_tag(src: &str, pos: usize, tag: &str) -> bool {
    let bytes = src.as_bytes();
    let t = tag.as_bytes();
    if pos + 2 + t.len() > bytes.len() || bytes[pos] != b'<' || bytes[pos + 1] != b'/' {
        return false;
    }
    if !bytes[pos + 2..pos + 2 + t.len()].eq_ignore_ascii_case(t) {
        return false;
    }
    bytes
        .get(pos + 2 + t.len())
        .is_some_and(|&next| next.is_ascii_whitespace() || next == b'>')
}

/// Extract an HTML attribute value (quoted or unquoted, ASCII case-insensitive name) from a tag header.
fn extract_attr_value<'a>(tag_header: &'a str, attr_name: &str) -> Option<&'a str> {
    let bytes = tag_header.as_bytes();
    let name_bytes = attr_name.as_bytes();
    let mut i = 0usize;
    let mut in_quote: u8 = 0;

    while i < bytes.len() {
        let b = bytes[i];
        if in_quote != 0 {
            if b == in_quote {
                in_quote = 0;
            }
            i += 1;
            continue;
        }
        if b == b'"' || b == b'\'' {
            in_quote = b;
            i += 1;
            continue;
        }

        if i + name_bytes.len() < bytes.len()
            && bytes[i..i + name_bytes.len()].eq_ignore_ascii_case(name_bytes)
            && (i == 0 || bytes[i - 1].is_ascii_whitespace())
        {
            let mut j = i + name_bytes.len();
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b'=' {
                j += 1;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j >= bytes.len() {
                    return None;
                }
                if bytes[j] == b'"' || bytes[j] == b'\'' {
                    let q = bytes[j];
                    let val_start = j + 1;
                    let mut val_end = val_start;
                    while val_end < bytes.len() && bytes[val_end] != q {
                        val_end += 1;
                    }
                    return Some(&tag_header[val_start..val_end]);
                }
                let val_start = j;
                let mut val_end = val_start;
                while val_end < bytes.len()
                    && !bytes[val_end].is_ascii_whitespace()
                    && bytes[val_end] != b'>'
                {
                    val_end += 1;
                }
                return Some(&tag_header[val_start..val_end]);
            }
        }
        i += 1;
    }
    None
}

/// Locate `<table ... id="target_id" ...> ... </table>` while tracking nested `<table>` depth.
fn extract_table_by_id<'a>(html: &'a str, target_id: &str) -> Option<&'a str> {
    let mut pos = 0usize;
    let bytes = html.as_bytes();
    while pos < bytes.len() {
        let rel = html[pos..].find('<')?;
        let start = pos + rel;
        if starts_with_open_tag(html, start, "table")
            && let Some(gt) = find_tag_end(html, start)
        {
            let tag_header = &html[start..=gt];
            if extract_attr_value(tag_header, "id")
                .is_some_and(|v| v.eq_ignore_ascii_case(target_id))
            {
                // Walk forward tracking nested <table> depth until matching </table>.
                let mut depth = 1usize;
                let mut scan = gt + 1;
                while scan < bytes.len() {
                    let Some(r) = html[scan..].find('<') else {
                        break;
                    };
                    let p = scan + r;
                    if starts_with_open_tag(html, p, "table") {
                        depth += 1;
                        scan = find_tag_end(html, p).map_or(p + 6, |e| e + 1);
                    } else if starts_with_close_tag(html, p, "table") {
                        let end = find_tag_end(html, p).unwrap_or(p + 7);
                        depth -= 1;
                        if depth == 0 {
                            return Some(&html[start..=end]);
                        }
                        scan = end + 1;
                    } else {
                        scan = p + 1;
                    }
                }
            }
            pos = gt + 1;
            continue;
        }
        pos = start + 1;
    }
    None
}

fn next_tag_block<'a>(src: &'a str, from: usize, tag: &str) -> Option<(&'a str, usize)> {
    let bytes = src.as_bytes();
    let mut pos = from;
    while pos < bytes.len() {
        let rel = src[pos..].find('<')?;
        let start = pos + rel;
        if starts_with_open_tag(src, start, tag) {
            let open_end = find_tag_end(src, start)?;
            let inner_start = open_end + 1;
            let mut scan = inner_start;
            while scan < bytes.len() {
                let r = src[scan..].find('<')?;
                let p = scan + r;
                if starts_with_close_tag(src, p, tag) {
                    let close_end = find_tag_end(src, p)?;
                    return Some((&src[inner_start..p], close_end + 1));
                }
                scan = p + 1;
            }
            return None;
        }
        pos = start + 1;
    }
    None
}

fn collect_cells(row: &str) -> Vec<&str> {
    let mut cells = Vec::with_capacity(8);
    let mut pos = 0usize;
    while let Some((cell, next_pos)) = next_tag_block(row, pos, "td") {
        cells.push(cell);
        pos = next_pos;
    }
    cells
}

fn extract_full_name(cell: &str) -> Option<String> {
    let mut pos = 0usize;
    let bytes = cell.as_bytes();
    while pos < bytes.len() {
        let rel = cell[pos..].find('<')?;
        let start = pos + rel;
        if starts_with_open_tag(cell, start, "a")
            && let Some(gt) = find_tag_end(cell, start)
        {
            let header = &cell[start..=gt];
            let has_full_name = extract_attr_value(header, "class").is_some_and(|cls| {
                cls.split_whitespace()
                    .any(|tok| tok.eq_ignore_ascii_case("full-name"))
            });
            if has_full_name {
                let mut scan = gt + 1;
                while scan < bytes.len() {
                    let r = cell[scan..].find('<')?;
                    let p = scan + r;
                    if starts_with_close_tag(cell, p, "a") {
                        let name = strip_html_tags(&cell[gt + 1..p]);
                        return if name.is_empty() { None } else { Some(name) };
                    }
                    scan = p + 1;
                }
            }
            pos = gt + 1;
            continue;
        }
        pos = start + 1;
    }
    None
}

fn extract_local_href(cell: &str) -> Option<&str> {
    let marker = "crypto/exchanges/local/";
    let start = cell.find(marker)?;
    let rest = &cell[start..];
    let end = rest.find(['"', '\'', ' ', '>'])?;
    Some(&rest[..end])
}

fn extract_paren_pct(text: &str) -> Option<f64> {
    let en = to_ascii_digits(text);
    let open = en.find('(')?;
    let close = en[open + 1..].find(')')?;
    let inner = en[open + 1..open + 1 + close].replace('%', "");
    inner.trim().parse::<f64>().ok().filter(|v| v.is_finite())
}

/// Strip HTML tags (respecting quoted `>` attributes), decode entities (`&amp;` last),
/// and collapse whitespace in `O(N)`.
pub fn strip_html_tags(input: &str) -> String {
    let mut raw = String::with_capacity(input.len());
    let mut in_tag = false;
    let mut quote: Option<char> = None;

    for ch in input.chars() {
        if in_tag {
            if let Some(q) = quote {
                if ch == q {
                    quote = None;
                }
            } else if ch == '"' || ch == '\'' {
                quote = Some(ch);
            } else if ch == '>' {
                in_tag = false;
            }
        } else if ch == '<' {
            in_tag = true;
            raw.push(' ');
        } else {
            raw.push(ch);
        }
    }

    // Decode named/numeric entities with `&amp;` strictly LAST to prevent double-unescaping.
    let decoded = raw
        .replace("&nbsp;", " ")
        .replace("&zwnj;", "\u{200C}")
        .replace("&#8204;", "\u{200C}")
        .replace("&#x200c;", "\u{200C}")
        .replace("&#x200C;", "\u{200C}")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&");

    let mut out = String::with_capacity(decoded.len());
    let mut prev_space = true;
    for ch in decoded.chars() {
        if ch.is_whitespace() {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(ch);
            prev_space = false;
        }
    }
    if out.ends_with(' ') {
        out.pop();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_tgju_assets1_table_with_comments_uppercase_quoted_gt_and_zwnj() {
        let html = r#"
        <html><body>
        <!-- <table id="assets1"><tr><td>FAKE</td></tr></table> -->
        <div id="assets1">decoy</div>
        <TABLE class="data" ID="assets1">
          <thead><tr><th>صرافی</th></tr></thead>
          <tbody>
            <TR>
              <!-- <td>commented out cell</td> -->
              <TD><a href="crypto/exchanges/local/bitpin" class="link full-name">بیت&zwnj;پین</a></TD>
              <TD title="ask > bid">2,978,320</TD>
              <TD>2,975,000</TD>
              <TD><span class="low" title="x > y">(-0.45%)</span></TD>
              <TD>2,999,550</TD>
              <TD>2,965,210</TD>
              <TD>۱۴۰۵/۰۹/۱۷ - ۱۹:۱۲</TD>
            </TR>
            <tr>
              <td><a href="crypto/exchanges/local/wallex" class="full-name">والکس</a></td>
              <td>2,990,660</td>
              <td>2,989,220</td>
              <td>(-0.46%)</td>
              <td>3,009,000</td>
              <td>2,965,000</td>
              <td>۱۴۰۵/۰۹/۱۷ - ۱۹:۱۲</td>
            </tr>
          </tbody>
        </TABLE>
        </body></html>"#;

        let rows = parse_tgju_usdt_html(html);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].slug, "bitpin");
        assert_eq!(rows[0].ask_toman, 297_832);
        assert_eq!(rows[0].bid_toman, 297_500);
        assert_eq!(rows[0].change_24h_pct, Some(-0.45));
        assert_eq!(rows[1].slug, "wallex");
        assert_eq!(rows[1].ask_toman, 299_066);
    }
}
