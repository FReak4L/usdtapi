//! Tier-2 Aggregator: Zero-regex, zero-`scraper`, `O(N)` streaming HTML table scanner
//! for `https://www.tgju.org/crypto/exchanges/local/asset/usdt` (`<table id="assets1">`).
//!
//! Immune to `ReDoS` and eliminates `html5ever`/`scraper`/`regex` (~45 transitive crates).

use std::time::Duration;

use reqwest::Client;

use crate::domain::{RawExchangeQuote, SourceId, SourceTier, parse_rial_str_to_toman};
use crate::jalali::{normalize_exchange_slug, parse_jalali_stamp, to_ascii_digits};
use crate::sources::SourceError;

const TGJU_USDT_URL: &str = "https://www.tgju.org/crypto/exchanges/local/asset/usdt";

/// Fetch and parse TGJU's Iranian USDT exchange table.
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

    let html = res.text().await.map_err(|e| SourceError::Transport {
        source_id: SourceId::TgjuUsdt,
        message: e.to_string(),
    })?;

    let quotes = parse_tgju_usdt_html(&html);
    if quotes.is_empty() {
        return Err(SourceError::Empty {
            source_id: SourceId::TgjuUsdt,
        });
    }
    Ok(quotes)
}

/// Deterministic `O(N)` streaming scanner extracting rows from `<table id="assets1">`.
///
/// Column layout on TGJU:
/// - `td[0]`: Exchange name (`.full-name` anchor) & relative `href`
/// - `td[1]`: Exchange sell price (`ask`, in Rials -> `/10` Toman)
/// - `td[2]`: Exchange buy price (`bid`, in Rials -> `/10` Toman)
/// - `td[3]`: 24h change containing `(+/-X.XX%)`
/// - `td[4]`: 24h high (Rials)
/// - `td[5]`: 24h low (Rials)
/// - `td[6]`: Jalali timestamp (`۱۴۰۵/۰۹/۱۷ - ۱۹:۱۲`)
pub fn parse_tgju_usdt_html(html: &str) -> Vec<RawExchangeQuote> {
    let Some(table_slice) = extract_table_by_id(html, "assets1") else {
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

fn extract_table_by_id<'a>(html: &'a str, target_id: &str) -> Option<&'a str> {
    let double_quoted = format!("id=\"{target_id}\"");
    let single_quoted = format!("id='{target_id}'");
    let id_pos = html
        .find(&double_quoted)
        .or_else(|| html.find(&single_quoted))?;
    let table_start = html[..id_pos].rfind("<table")?;
    let rest = &html[table_start..];
    let table_end = rest.find("</table>")?;
    Some(&rest[..table_end + "</table>".len()])
}

fn next_tag_block<'a>(src: &'a str, from: usize, tag: &str) -> Option<(&'a str, usize)> {
    let open = format!("<{tag}");
    let close = format!("</{tag}>");
    let rel_start = src[from..].find(&open)?;
    let abs_start = from + rel_start;
    let tag_gt = src[abs_start..].find('>')?;
    let inner_start = abs_start + tag_gt + 1;
    let rel_end = src[inner_start..].find(&close)?;
    let inner_end = inner_start + rel_end;
    Some((&src[inner_start..inner_end], inner_end + close.len()))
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
    let idx = cell
        .find("class=\"full-name\"")
        .or_else(|| cell.find("class='full-name'"))?;
    let after = &cell[idx..];
    let gt = after.find('>')?;
    let end = after[gt + 1..].find("</a>")?;
    let name = strip_html_tags(&after[gt + 1..gt + 1 + end]);
    if name.is_empty() { None } else { Some(name) }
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
    inner.trim().parse::<f64>().ok()
}

/// Strip HTML tags, decode core HTML entities, and collapse whitespace in `O(N)`.
pub fn strip_html_tags(input: &str) -> String {
    let mut raw = String::with_capacity(input.len());
    let mut in_tag = false;
    for ch in input.chars() {
        match ch {
            '<' => {
                in_tag = true;
                raw.push(' ');
            }
            '>' => {
                in_tag = false;
            }
            _ if !in_tag => raw.push(ch),
            _ => {}
        }
    }

    let decoded = raw
        .replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">");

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
    fn parses_tgju_assets1_table_without_regex() {
        let html = r#"
        <html><body>
        <table id="assets1">
          <thead><tr><th>صرافی</th><th>فروش</th><th>خرید</th><th>تغییر</th><th>بیشترین</th><th>کمترین</th><th>زمان</th></tr></thead>
          <tbody>
            <tr>
              <td><a href="crypto/exchanges/local/wallex" class="full-name">والکس</a></td>
              <td>2,990,660</td>
              <td>2,989,220</td>
              <td><span class="low">(-0.46%)</span></td>
              <td>3,009,000</td>
              <td>2,965,000</td>
              <td>۱۴۰۵/۰۹/۱۷ - ۱۹:۱۲</td>
            </tr>
            <tr>
              <td><a href="crypto/exchanges/local/nobitex" class="full-name">نوبیتکس</a></td>
              <td>2,999,510</td>
              <td>2,995,000</td>
              <td>(+0.12%)</td>
              <td>3,010,000</td>
              <td>2,980,000</td>
              <td>۱۴۰۵/۰۹/۰۹ - ۱۴:۲۲</td>
            </tr>
          </tbody>
        </table>
        </body></html>"#;

        let rows = parse_tgju_usdt_html(html);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].slug, "wallex");
        assert_eq!(rows[0].ask_toman, 299_066);
        assert_eq!(rows[0].bid_toman, 298_922);
        assert_eq!(rows[0].change_24h_pct, Some(-0.46));
        assert!(rows[0].quoted_at_unix.is_some());
        assert_eq!(
            rows[0].url,
            "https://www.tgju.org/crypto/exchanges/local/wallex"
        );
        assert_eq!(rows[1].slug, "nobitex");
        assert_eq!(rows[1].ask_toman, 299_951);
    }
}
