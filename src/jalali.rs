//! Zero-dependency Gregorian RFC 3339, Jalali (Solar Hijri) calendar,
//! Tehran time (`UTC+03:30`, fixed — Iran abolished DST in 2022), and
//! Persian/Arabic digit & exchange slug normalization.
//!
//! Algorithms:
//! - Gregorian civil <-> epoch days: Howard Hinnant's O(1) integer algorithm.
//! - Gregorian <-> Jalali: Kazimierz Borkowski's exact astronomical cycle algorithm.

#[cfg(not(target_arch = "wasm32"))]
use std::time::{SystemTime, UNIX_EPOCH};

/// Fixed Iran Standard Time offset in seconds (`+03:30` = `12_600` seconds).
pub const TEHRAN_OFFSET_SECS: i64 = 3 * 3600 + 30 * 60;

/// Current Unix epoch timestamp in whole seconds.
#[cfg(not(target_arch = "wasm32"))]
pub fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

/// Civil date-time tuple.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CivilDateTime {
    pub year: i32,
    pub month: u8,
    pub day: u8,
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
}

/// Convert Unix epoch seconds to UTC Gregorian [`CivilDateTime`] in O(1).
pub fn unix_to_utc(unix_secs: i64) -> CivilDateTime {
    let days = unix_secs.div_euclid(86_400);
    let secs_of_day = unix_secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = (secs_of_day / 3600) as u8;
    let minute = ((secs_of_day % 3600) / 60) as u8;
    let second = (secs_of_day % 60) as u8;
    CivilDateTime {
        year,
        month,
        day,
        hour,
        minute,
        second,
    }
}

/// Format Unix epoch seconds as strict UTC RFC 3339 (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn format_rfc3339_utc(unix_secs: i64) -> String {
    let dt = unix_to_utc(unix_secs);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        dt.year, dt.month, dt.day, dt.hour, dt.minute, dt.second
    )
}

/// Format Unix epoch seconds as Tehran Gregorian date (`YYYY-MM-DD`).
pub fn tehran_gregorian_day(unix_secs: i64) -> String {
    let dt = unix_to_utc(unix_secs + TEHRAN_OFFSET_SECS);
    format!("{:04}-{:02}-{:02}", dt.year, dt.month, dt.day)
}

/// Format Unix epoch seconds as Tehran Jalali timestamp (`YYYY/MM/DD - HH:MM`).
pub fn format_jalali_tehran(unix_secs: i64) -> String {
    let dt = unix_to_utc(unix_secs + TEHRAN_OFFSET_SECS);
    let (jy, jm, jd) = gregorian_to_jalali(dt.year, dt.month, dt.day);
    format!("{jy:04}/{jm:02}/{jd:02} - {:02}:{:02}", dt.hour, dt.minute)
}

/// Format Unix epoch seconds as Tehran Jalali date only (`YYYY/MM/DD`).
pub fn format_jalali_day(unix_secs: i64) -> String {
    let dt = unix_to_utc(unix_secs + TEHRAN_OFFSET_SECS);
    let (jy, jm, jd) = gregorian_to_jalali(dt.year, dt.month, dt.day);
    format!("{jy:04}/{jm:02}/{jd:02}")
}

/// Howard Hinnant's O(1) days-since-1970-01-01 to Gregorian `(year, month, day)`.
pub fn civil_from_days(z: i64) -> (i32, u8, u8) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = (y + i64::from(m <= 2)) as i32;
    (year, m as u8, d as u8)
}

/// Howard Hinnant's O(1) Gregorian `(year, month, day)` to days-since-1970-01-01.
pub fn days_from_civil(year: i32, month: u8, day: u8) -> i64 {
    let y = i64::from(year) - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

/// Validate a `YYYY-MM-DD` Gregorian calendar date strictly (ASCII digits + real day-in-month).
pub fn is_valid_gregorian_day(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 10
        || b[4] != b'-'
        || b[7] != b'-'
        || !b[0..4].iter().all(u8::is_ascii_digit)
        || !b[5..7].iter().all(u8::is_ascii_digit)
        || !b[8..10].iter().all(u8::is_ascii_digit)
    {
        return false;
    }
    let Ok(year) = s[0..4].parse::<i32>() else {
        return false;
    };
    let Ok(month) = s[5..7].parse::<u8>() else {
        return false;
    };
    let Ok(day) = s[8..10].parse::<u8>() else {
        return false;
    };
    if !(1970..=2100).contains(&year) || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return false;
    }
    let days = days_from_civil(year, month, day);
    civil_from_days(days) == (year, month, day)
}

/// Convert Gregorian `(gy, gm, gd)` to Jalali `(jy, jm, jd)` in O(1) integer math.
pub fn gregorian_to_jalali(gy: i32, gm: u8, gd: u8) -> (i32, u8, u8) {
    const G_D_M: [i32; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    let gm_clamped = gm.clamp(1, 12);
    let gy2 = if gm_clamped > 2 { gy + 1 } else { gy };
    let mut days = 355_666 + (365 * gy) + (gy2 + 3).div_euclid(4) - (gy2 + 99).div_euclid(100)
        + (gy2 + 399).div_euclid(400)
        + i32::from(gd)
        + G_D_M[usize::from(gm_clamped - 1)];

    let mut jy = -1595 + 33 * days.div_euclid(12_053);
    days = days.rem_euclid(12_053);
    jy += 4 * days.div_euclid(1461);
    days = days.rem_euclid(1461);
    if days > 365 {
        jy += (days - 1) / 365;
        days = (days - 1) % 365;
    }

    let (jm, jd) = if days < 186 {
        (1 + days / 31, 1 + (days % 31))
    } else {
        (7 + (days - 186) / 30, 1 + ((days - 186) % 30))
    };
    (jy, jm as u8, jd as u8)
}

/// Convert Jalali `(jy, jm, jd)` to Gregorian `(gy, gm, gd)` in O(1) integer math.
pub fn jalali_to_gregorian(jy: i32, jm: u8, jd: u8) -> (i32, u8, u8) {
    let jm_safe = jm.clamp(1, 12);
    let jy_adj = jy + 1595;
    let mut days = -355_668
        + (365 * jy_adj)
        + (jy_adj.div_euclid(33) * 8)
        + ((jy_adj.rem_euclid(33) + 3) / 4)
        + i32::from(jd)
        + if jm_safe < 7 {
            i32::from(jm_safe - 1) * 31
        } else {
            i32::from(jm_safe - 7) * 30 + 186
        };

    let mut gy = 400 * days.div_euclid(146_097);
    days = days.rem_euclid(146_097);
    if days > 36_524 {
        days -= 1;
        gy += 100 * (days / 36_524);
        days %= 36_524;
        if days >= 365 {
            days += 1;
        }
    }
    gy += 4 * (days / 1461);
    days %= 1461;
    if days > 365 {
        gy += (days - 1) / 365;
        days = (days - 1) % 365;
    }

    let mut gd = days + 1;
    let is_leap = (gy % 4 == 0 && gy % 100 != 0) || (gy % 400 == 0);
    let sal_a = [
        0,
        31,
        if is_leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let mut gm = 1u8;
    while usize::from(gm) < sal_a.len() && gd > sal_a[usize::from(gm)] {
        gd -= sal_a[usize::from(gm)];
        gm += 1;
    }
    (gy, gm, gd as u8)
}

/// Convert a Tehran Jalali timestamp (`jy/jm/jd hour:minute`) into Unix UTC seconds.
///
/// Validates exact calendar round-trip (rejecting e.g. day 31 in months 7–12 and
/// Esfand 30 in non-leap years).
pub fn jalali_tehran_to_unix(jy: i32, jm: u8, jd: u8, hour: u8, minute: u8) -> Option<i64> {
    if !(1300..=1600).contains(&jy)
        || !(1..=12).contains(&jm)
        || !(1..=31).contains(&jd)
        || hour > 23
        || minute > 59
    {
        return None;
    }
    let (gy, gm, gd) = jalali_to_gregorian(jy, jm, jd);
    if gregorian_to_jalali(gy, gm, gd) != (jy, jm, jd) {
        return None;
    }
    let days = days_from_civil(gy, gm, gd);
    let tehran_secs = days * 86_400 + i64::from(hour) * 3600 + i64::from(minute) * 60;
    Some(tehran_secs - TEHRAN_OFFSET_SECS)
}

/// Parse a Jalali stamp string such as `"۱۴۰۵/۰۹/۱۷ - ۱۹:۱۲"` into Unix UTC seconds.
pub fn parse_jalali_stamp(input: &str) -> Option<i64> {
    let en = to_ascii_digits(input);
    let mut nums = [0i32; 5];
    let mut idx = 0usize;
    let mut cur: i32 = 0;
    let mut in_num = false;

    for b in en.bytes() {
        if b.is_ascii_digit() {
            cur = cur.saturating_mul(10).saturating_add(i32::from(b - b'0'));
            in_num = true;
        } else if in_num {
            if idx < 5 {
                nums[idx] = cur;
                idx += 1;
            }
            cur = 0;
            in_num = false;
        }
    }
    if in_num && idx < 5 {
        nums[idx] = cur;
        idx += 1;
    }
    if idx < 5 {
        return None;
    }
    let jm = u8::try_from(nums[1]).ok()?;
    let jd = u8::try_from(nums[2]).ok()?;
    let hour = u8::try_from(nums[3]).ok()?;
    let minute = u8::try_from(nums[4]).ok()?;
    jalali_tehran_to_unix(nums[0], jm, jd, hour, minute)
}

/// Convert Persian (`۰-۹`) and Arabic-Indic (`٠-٩`) digits to ASCII `0-9`.
pub fn to_ascii_digits(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\u{06F0}'..='\u{06F9}' => {
                out.push(char::from(b'0' + (ch as u32 - 0x06F0) as u8));
            }
            '\u{0660}'..='\u{0669}' => {
                out.push(char::from(b'0' + (ch as u32 - 0x0660) as u8));
            }
            '\u{064A}' => out.push('\u{06CC}'), // Arabic yeh -> Persian yeh
            '\u{0643}' => out.push('\u{06A9}'), // Arabic kaf -> Persian kaf
            _ => out.push(ch),
        }
    }
    out
}

/// Parse an RFC 3339 UTC timestamp (`YYYY-MM-DDTHH:MM:SS(.sss)?Z`) into Unix seconds.
pub fn parse_rfc3339_utc_to_unix(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if trimmed.len() < 20 || !trimmed.ends_with('Z') {
        return None;
    }
    let bytes = trimmed.as_bytes();
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || (bytes[10] != b'T' && bytes[10] != b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
        || !bytes[11..13].iter().all(u8::is_ascii_digit)
        || !bytes[14..16].iter().all(u8::is_ascii_digit)
        || !bytes[17..19].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let frac = &bytes[19..bytes.len() - 1];
    let valid_frac = frac.is_empty()
        || ((2..=10).contains(&frac.len())
            && frac[0] == b'.'
            && frac[1..].iter().all(u8::is_ascii_digit));
    if !valid_frac {
        return None;
    }
    let date_part = trimmed.get(0..10)?;
    if !is_valid_gregorian_day(date_part) {
        return None;
    }
    let year: i32 = trimmed.get(0..4)?.parse().ok()?;
    let month: u8 = trimmed.get(5..7)?.parse().ok()?;
    let day: u8 = trimmed.get(8..10)?.parse().ok()?;
    let hour: i64 = trimmed.get(11..13)?.parse().ok()?;
    let minute: i64 = trimmed.get(14..16)?.parse().ok()?;
    let second: i64 = trimmed.get(17..19)?.parse().ok()?;
    if !(0..=23).contains(&hour) || !(0..=59).contains(&minute) || !(0..=60).contains(&second) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    Some(days * 86_400 + hour * 3_600 + minute * 60 + second.min(59))
}

/// Normalize an exchange name into a canonical slug for deduplication and blocklist matching.
///
/// Maps well-known Persian exchange names and known TGJU URL typos to their canonical English
/// slugs so Tier-1 direct API connectors deduplicate cleanly against Tier-2 TGJU rows.
pub fn normalize_exchange_slug(raw: &str) -> String {
    let normalized = to_ascii_digits(raw);
    let compact: String = normalized
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '\u{200C}' && *c != '-' && *c != '_')
        .flat_map(char::to_lowercase)
        .collect();

    match compact.as_str() {
        "nobitex" | "نوبیتکس" => "nobitex".to_owned(),
        "wallex" | "والکس" => "wallex".to_owned(),
        "bitpin" | "بیتپین" => "bitpin".to_owned(),
        "ompfinex" | "اوامپیفینکس" | "اوامپیافینکس" => "ompfinex".to_owned(),
        "ramzinex" | "رمزینکس" => "ramzinex".to_owned(),
        "tabdeal" | "تبدیل" => "tabdeal".to_owned(),
        "abantether" | "abanetether" | "آبانتتر" | "ابانتتر" => {
            "abantether".to_owned()
        }
        "tetherland" | "تترلند" => "tetherland".to_owned(),
        "bit24" | "bit24pro" | "بیت24" | "بیت۲۴" => "bit24".to_owned(),
        "pooleno" | "پولنو" => "pooleno".to_owned(),
        "exir" | "اکسیر" => "exir".to_owned(),
        "okex" | "okexchange" | "اوکیاکسچنج" => "okex".to_owned(),
        "sarmayex" | "سرمایکس" | "سرمایهکس" | "سرمایهاکس" => {
            "sarmayex".to_owned()
        }
        "bitbarg" | "بیتبرگ" => "bitbarg".to_owned(),
        "ariomex" | "ariomexex" | "آریومکس" => "ariomex".to_owned(),
        "asacoin" | "asacoine" | "آساکوین" => "asacoin".to_owned(),
        "aryaexchange" | "aryaexchangeexchange" | "آریااکسچنج" => {
            "aryaexchange".to_owned()
        }
        _ => compact,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_known_epoch_matches() {
        assert_eq!(format_rfc3339_utc(0), "1970-01-01T00:00:00Z");
        // 2026-12-08T15:42:00Z -> 1796744520
        let days = days_from_civil(2026, 12, 8);
        let ts = days * 86_400 + 15 * 3600 + 42 * 60;
        assert_eq!(format_rfc3339_utc(ts), "2026-12-08T15:42:00Z");
    }

    #[test]
    fn jalali_roundtrip_nowruz_and_2026() {
        // 2024-03-20 (leap Gregorian) == 1403/01/01 (Nowruz 1403)
        assert_eq!(gregorian_to_jalali(2024, 3, 20), (1403, 1, 1));
        assert_eq!(jalali_to_gregorian(1403, 1, 1), (2024, 3, 20));

        // 2026-12-08 == 1405/09/17
        assert_eq!(gregorian_to_jalali(2026, 12, 8), (1405, 9, 17));
        assert_eq!(jalali_to_gregorian(1405, 9, 17), (2026, 12, 8));
    }

    #[test]
    fn parse_persian_jalali_stamp_to_unix_and_back() {
        let ts = parse_jalali_stamp("۱۴۰۵/۰۹/۱۷ - ۱۹:۱۲");
        assert!(ts.is_some());
        if let Some(unix) = ts {
            assert_eq!(format_jalali_tehran(unix), "1405/09/17 - 19:12");
        }
    }

    #[test]
    fn canonical_slug_deduplicates_persian_and_english() {
        assert_eq!(normalize_exchange_slug("نوبیتکس"), "nobitex");
        assert_eq!(normalize_exchange_slug("بیت پین"), "bitpin");
        assert_eq!(normalize_exchange_slug("بیت\u{200c}پین"), "bitpin");
        assert_eq!(normalize_exchange_slug("او ام پی فینکس"), "ompfinex");
        assert_eq!(normalize_exchange_slug("پول نو"), "pooleno");
        assert_eq!(normalize_exchange_slug("abanetether"), "abantether");
        assert_eq!(normalize_exchange_slug("ok-ex"), "okex");
        assert_eq!(normalize_exchange_slug("اوکی اکسچنج"), "okex");
        assert_eq!(normalize_exchange_slug("سرمایکس"), "sarmayex");
        assert_eq!(normalize_exchange_slug("ariomexex"), "ariomex");
        assert_eq!(
            parse_rfc3339_utc_to_unix("2026-12-08T15:42:00.123Z"),
            Some(1_796_744_520)
        );
    }

    #[test]
    fn gregorian_day_and_rfc3339_reject_signs_and_trailing_junk() {
        assert!(is_valid_gregorian_day("2026-01-01"));
        assert!(!is_valid_gregorian_day("2026-+1-+1"));
        assert!(!is_valid_gregorian_day("+026-01-01"));
        assert!(!is_valid_gregorian_day("2026-02-29"));

        assert_eq!(
            parse_rfc3339_utc_to_unix("2026-12-08T15:42:00Z"),
            Some(1_796_744_520)
        );
        assert_eq!(
            parse_rfc3339_utc_to_unix("2026-12-08T15:42:00.123456789Z"),
            Some(1_796_744_520)
        );
        assert_eq!(parse_rfc3339_utc_to_unix("2026-12-08T15:42:00junkZ"), None);
        assert_eq!(parse_rfc3339_utc_to_unix("2026-12-08T15:42:00.Z"), None);
        assert_eq!(
            parse_rfc3339_utc_to_unix("2026-12-08T15:42:00.1234567890Z"),
            None
        );
        assert_eq!(parse_rfc3339_utc_to_unix("2026-+1-+1T15:42:00Z"), None);
        assert_eq!(parse_rfc3339_utc_to_unix("2026-12-08T+5:42:00Z"), None);
        assert_eq!(parse_rfc3339_utc_to_unix("2026-12-08T15:+2:00Z"), None);
        assert_eq!(parse_rfc3339_utc_to_unix("2026-12-08T15:42:+0Z"), None);
    }
}
