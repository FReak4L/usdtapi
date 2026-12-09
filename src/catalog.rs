//! Single compile-time source of truth (`ASSET_CATALOG`) for all empirically
//! verified live assets across Crypto (`Binance Vision` + live `TON` fallback),
//! TGJU Gold/Coins/Silver/Melted/Bubbles, and TGJU Fiat Currencies.
//!
//! Every key, `TRADING` status, and unit multiplier in this catalog was verified
//! live against upstream APIs:
//! - Only `price_jpy` uses a 100-unit lot multiplier (`rial_per_unit_divisor = 1000`).
//! - `price_iqd`, `price_amd`, and `price_krw` are quoted per 1 unit (`divisor = 10`).
//! - Halted `BREAK` Binance symbols (`TONUSDT`, `DAIUSDT`, `MATICUSDT`, `RNDRUSDT`,
//!   `FTMUSDT`, `EOSUSDT`, `XMRUSDT`) are excluded; live `TON` is derived from
//!   `Wallex`/`Exir` `TON/IRT` books at zero extra HTTP cost.

use serde::{Deserialize, Serialize};

use crate::domain::AssetCategory;

/// Broad asset classification used by unified `/api/v1/assets` discovery & converter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogCategory {
    Stablecoin,
    Crypto,
    Gold,
    Coin,
    Fiat,
}

impl CatalogCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stablecoin => "stablecoin",
            Self::Crypto => "crypto",
            Self::Gold => "gold",
            Self::Coin => "coin",
            Self::Fiat => "fiat",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "stablecoin" | "stable" => Some(Self::Stablecoin),
            "crypto" => Some(Self::Crypto),
            "gold" | "metals" => Some(Self::Gold),
            "coin" | "coins" => Some(Self::Coin),
            "fiat" | "forex" | "currency" => Some(Self::Fiat),
            _ => None,
        }
    }
}

/// Declarative specification for a cryptocurrency asset.
#[derive(Debug, Clone, Copy)]
pub struct CryptoSpec {
    pub binance_pair: Option<&'static str>,
    pub symbol: &'static str,
    pub aliases: &'static [&'static str],
    pub name_en: &'static str,
    pub name_fa: &'static str,
    pub display_decimals: u8,
}

/// Declarative specification for a TGJU `ajax.json` gold, coin, silver, bubble, or fiat asset.
#[derive(Debug, Clone, Copy)]
pub struct TgjuSpec {
    pub key: &'static str,
    pub symbol: &'static str,
    pub aliases: &'static [&'static str],
    pub name_en: &'static str,
    pub name_fa: &'static str,
    pub category: AssetCategory,
    /// `None` for USD-quoted global spot metals (`ons`, `silver`, `platinum`, `palladium`).
    /// `Some(10)` for standard 1-unit Iranian Rial quotes (`Toman = Rial / 10`).
    /// `Some(1000)` for 100-unit Iranian Rial quotes (ONLY `price_jpy`!).
    pub rial_per_unit_divisor: Option<i64>,
    /// Raw TGJU lot multiplier (`100` for `price_jpy`, `1` for all other assets).
    pub unit_multiplier: u32,
}

/// 40 live verified `TRADING` Binance Vision symbols (fetched in 2×20 gzip weight-4 batches)
/// plus `TON` (derived live from Wallex/Exir `TON/IRT` since `TONUSDT` is `BREAK` on Binance).
pub const CRYPTO_CATALOG: &[CryptoSpec] = &[
    // Core L1 & Payments (17 incl. TON)
    CryptoSpec {
        binance_pair: Some("BTCUSDT"),
        symbol: "BTC",
        aliases: &["BITCOIN"],
        name_en: "Bitcoin",
        name_fa: "بیت‌کوین",
        display_decimals: 8,
    },
    CryptoSpec {
        binance_pair: Some("ETHUSDT"),
        symbol: "ETH",
        aliases: &["ETHEREUM"],
        name_en: "Ethereum",
        name_fa: "اتریوم",
        display_decimals: 8,
    },
    CryptoSpec {
        binance_pair: None,
        symbol: "TON",
        aliases: &["TONCOIN"],
        name_en: "Toncoin",
        name_fa: "تون‌کوین",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("BNBUSDT"),
        symbol: "BNB",
        aliases: &["BINANCE"],
        name_en: "BNB",
        name_fa: "بایننس‌کوین",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("SOLUSDT"),
        symbol: "SOL",
        aliases: &["SOLANA"],
        name_en: "Solana",
        name_fa: "سولانا",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("XRPUSDT"),
        symbol: "XRP",
        aliases: &["RIPPLE"],
        name_en: "XRP",
        name_fa: "ریپل",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("TRXUSDT"),
        symbol: "TRX",
        aliases: &["TRON"],
        name_en: "TRON",
        name_fa: "ترون",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("ADAUSDT"),
        symbol: "ADA",
        aliases: &["CARDANO"],
        name_en: "Cardano",
        name_fa: "کاردانو",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("DOGEUSDT"),
        symbol: "DOGE",
        aliases: &["DOGECOIN"],
        name_en: "Dogecoin",
        name_fa: "دوج‌کوین",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("LTCUSDT"),
        symbol: "LTC",
        aliases: &["LITECOIN"],
        name_en: "Litecoin",
        name_fa: "لایت‌کوین",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("BCHUSDT"),
        symbol: "BCH",
        aliases: &["BITCOINCASH"],
        name_en: "Bitcoin Cash",
        name_fa: "بیت‌کوین کش",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("AVAXUSDT"),
        symbol: "AVAX",
        aliases: &["AVALANCHE"],
        name_en: "Avalanche",
        name_fa: "آوالانچ",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("SUIUSDT"),
        symbol: "SUI",
        aliases: &[],
        name_en: "Sui",
        name_fa: "سویی",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("DOTUSDT"),
        symbol: "DOT",
        aliases: &["POLKADOT"],
        name_en: "Polkadot",
        name_fa: "پولکادات",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("NEARUSDT"),
        symbol: "NEAR",
        aliases: &[],
        name_en: "NEAR Protocol",
        name_fa: "نیر پروتکل",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("APTUSDT"),
        symbol: "APT",
        aliases: &["APTOS"],
        name_en: "Aptos",
        name_fa: "آپتوس",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("XLMUSDT"),
        symbol: "XLM",
        aliases: &["STELLAR"],
        name_en: "Stellar",
        name_fa: "استلار",
        display_decimals: 6,
    },
    // L2, Infra, Interop & Privacy (9)
    CryptoSpec {
        binance_pair: Some("LINKUSDT"),
        symbol: "LINK",
        aliases: &["CHAINLINK"],
        name_en: "Chainlink",
        name_fa: "چین‌لینک",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("ARBUSDT"),
        symbol: "ARB",
        aliases: &["ARBITRUM"],
        name_en: "Arbitrum",
        name_fa: "آربیتروم",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("OPUSDT"),
        symbol: "OP",
        aliases: &["OPTIMISM"],
        name_en: "Optimism",
        name_fa: "اپتیمیزم",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("POLUSDT"),
        symbol: "POL",
        aliases: &["MATIC", "POLYGON"],
        name_en: "Polygon",
        name_fa: "پالیگان",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("ATOMUSDT"),
        symbol: "ATOM",
        aliases: &["COSMOS"],
        name_en: "Cosmos",
        name_fa: "کازماس",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("HBARUSDT"),
        symbol: "HBAR",
        aliases: &["HEDERA"],
        name_en: "Hedera",
        name_fa: "هدرا",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("ZECUSDT"),
        symbol: "ZEC",
        aliases: &["ZCASH"],
        name_en: "Zcash",
        name_fa: "زی‌کش",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("DASHUSDT"),
        symbol: "DASH",
        aliases: &[],
        name_en: "Dash",
        name_fa: "دش",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("FILUSDT"),
        symbol: "FIL",
        aliases: &["FILECOIN"],
        name_en: "Filecoin",
        name_fa: "فایل‌کوین",
        display_decimals: 6,
    },
    // DeFi, AI & RWA (6)
    CryptoSpec {
        binance_pair: Some("UNIUSDT"),
        symbol: "UNI",
        aliases: &["UNISWAP"],
        name_en: "Uniswap",
        name_fa: "یونی‌سواپ",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("AAVEUSDT"),
        symbol: "AAVE",
        aliases: &[],
        name_en: "Aave",
        name_fa: "آوه",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("FETUSDT"),
        symbol: "FET",
        aliases: &["ASI"],
        name_en: "Artificial Superintelligence",
        name_fa: "فتچ ای‌آی",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("RENDERUSDT"),
        symbol: "RENDER",
        aliases: &["RNDR"],
        name_en: "Render",
        name_fa: "رندر",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("INJUSDT"),
        symbol: "INJ",
        aliases: &["INJECTIVE"],
        name_en: "Injective",
        name_fa: "اینجکتیو",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("TAOUSDT"),
        symbol: "TAO",
        aliases: &["BITTENSOR"],
        name_en: "Bittensor",
        name_fa: "بیت‌تنسور",
        display_decimals: 6,
    },
    // Telegram Ecosystem & High-Demand Memes (6)
    CryptoSpec {
        binance_pair: Some("NOTUSDT"),
        symbol: "NOT",
        aliases: &["NOTCOIN"],
        name_en: "Notcoin",
        name_fa: "نات‌کوین",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("DOGSUSDT"),
        symbol: "DOGS",
        aliases: &[],
        name_en: "DOGS",
        name_fa: "داگز",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("HMSTRUSDT"),
        symbol: "HMSTR",
        aliases: &["HAMSTER"],
        name_en: "Hamster Kombat",
        name_fa: "همستر کامبت",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("CATIUSDT"),
        symbol: "CATI",
        aliases: &["CATIZEN"],
        name_en: "Catizen",
        name_fa: "کتیزن",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("SHIBUSDT"),
        symbol: "SHIB",
        aliases: &["SHIBA"],
        name_en: "Shiba Inu",
        name_fa: "شیبا اینو",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("PEPEUSDT"),
        symbol: "PEPE",
        aliases: &[],
        name_en: "Pepe",
        name_fa: "پپه",
        display_decimals: 6,
    },
    // Tokenized Gold & Regulated Stablecoins (3)
    CryptoSpec {
        binance_pair: Some("PAXGUSDT"),
        symbol: "PAXG",
        aliases: &["PAXGOLD"],
        name_en: "PAX Gold",
        name_fa: "پکس گلد",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("XAUTUSDT"),
        symbol: "XAUT",
        aliases: &["TETHERGOLD"],
        name_en: "Tether Gold",
        name_fa: "تتر گلد",
        display_decimals: 6,
    },
    CryptoSpec {
        binance_pair: Some("USDCUSDT"),
        symbol: "USDC",
        aliases: &["USDCOIN"],
        name_en: "USD Coin",
        name_fa: "یواس‌دی کوین",
        display_decimals: 6,
    },
];

/// 31 empirically verified live TGJU Gold, Melted, Precious Metals, Coins, Retail & Bubbles.
pub const GOLD_CATALOG: &[TgjuSpec] = &[
    // Gold, Melted & Metals (15)
    TgjuSpec {
        key: "geram18",
        symbol: "GERAM18",
        aliases: &["GOLD18", "GOLD"],
        name_en: "18K Gold Gram (750)",
        name_fa: "طلای ۱۸ عیار (۷۵۰)",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "gold_740k",
        symbol: "GOLD740",
        aliases: &["GERAM18_740"],
        name_en: "18K Gold Gram (740)",
        name_fa: "طلای ۱۸ عیار (۷۴۰)",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "geram24",
        symbol: "GERAM24",
        aliases: &["GOLD24"],
        name_en: "24K Gold Gram",
        name_fa: "طلای ۲۴ عیار",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "gold_mini_size",
        symbol: "GOLD_USED",
        aliases: &["SECOND_HAND_GOLD"],
        name_en: "Second-Hand Gold Gram",
        name_fa: "طلای دست دوم",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "tgju_gold_irg18",
        symbol: "GOLD18_24H",
        aliases: &["IRG18"],
        name_en: "Online 18K Gold (24/7)",
        name_fa: "طلای ۱۸ عیار آنلاین (۲۴/۷)",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "mesghal",
        symbol: "MESGHAL",
        aliases: &[],
        name_en: "Gold Mesghal",
        name_fa: "مثقال طلا",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "gold_17",
        symbol: "MESGHAL_REAL",
        aliases: &[],
        name_en: "Gold Mesghal (Intrinsic)",
        name_fa: "مثقال طلا بدون حباب",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "gold_futures",
        symbol: "ABSHODEH",
        aliases: &["MELTED_GOLD"],
        name_en: "Melted Gold (Spot)",
        name_fa: "طلای آبشده نقدی",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "gold_17_transfer",
        symbol: "ABSHODEH_BUBBLE",
        aliases: &[],
        name_en: "Melted Gold Bubble",
        name_fa: "حباب آبشده",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "ons",
        symbol: "ONS",
        aliases: &["XAU", "GOLD_OUNCE"],
        name_en: "Global Gold Ounce",
        name_fa: "انس جهانی طلا",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: None,
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "silver",
        symbol: "XAG",
        aliases: &["SILVER_OUNCE"],
        name_en: "Global Silver Ounce",
        name_fa: "انس جهانی نقره",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: None,
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "silver_999",
        symbol: "SILVER999",
        aliases: &["SILVER"],
        name_en: "999 Silver Gram",
        name_fa: "گرم نقره ۹۹۹",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "silver_925",
        symbol: "SILVER925",
        aliases: &[],
        name_en: "925 Silver Gram",
        name_fa: "گرم نقره ۹۲۵",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "platinum",
        symbol: "XPT",
        aliases: &["PLATINUM"],
        name_en: "Global Platinum Ounce",
        name_fa: "انس جهانی پلاتین",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: None,
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "palladium",
        symbol: "XPD",
        aliases: &["PALLADIUM"],
        name_en: "Global Palladium Ounce",
        name_fa: "انس جهانی پالادیوم",
        category: AssetCategory::Gold,
        rial_per_unit_divisor: None,
        unit_multiplier: 1,
    },
    // Coins, Retail Coins, Intrinsic Value & Bubbles (16)
    TgjuSpec {
        key: "sekee",
        symbol: "SEKEE",
        aliases: &["EMAMI"],
        name_en: "Emami Coin",
        name_fa: "سکه امامی",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "sekeb",
        symbol: "SEKEB",
        aliases: &["BAHAR"],
        name_en: "Bahar Azadi Coin",
        name_fa: "سکه بهار آزادی",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "nim",
        symbol: "NIM",
        aliases: &["HALF_COIN"],
        name_en: "Half Coin",
        name_fa: "نیم سکه",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "rob",
        symbol: "ROB",
        aliases: &["QUARTER_COIN"],
        name_en: "Quarter Coin",
        name_fa: "ربع سکه",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "gerami",
        symbol: "GERAMI",
        aliases: &["GRAM_COIN"],
        name_en: "Gram Coin",
        name_fa: "سکه گرمی",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "retail_sekee",
        symbol: "RETAIL_SEKEE",
        aliases: &[],
        name_en: "Emami Coin (Retail)",
        name_fa: "سکه امامی (تک‌فروشی)",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "retail_sekeb",
        symbol: "RETAIL_SEKEB",
        aliases: &[],
        name_en: "Bahar Azadi Coin (Retail)",
        name_fa: "سکه بهار آزادی (تک‌فروشی)",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "retail_nim",
        symbol: "RETAIL_NIM",
        aliases: &[],
        name_en: "Half Coin (Retail)",
        name_fa: "نیم سکه (تک‌فروشی)",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "retail_rob",
        symbol: "RETAIL_ROB",
        aliases: &[],
        name_en: "Quarter Coin (Retail)",
        name_fa: "ربع سکه (تک‌فروشی)",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "retail_gerami",
        symbol: "RETAIL_GERAMI",
        aliases: &[],
        name_en: "Gram Coin (Retail)",
        name_fa: "سکه گرمی (تک‌فروشی)",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "sekee_real",
        symbol: "SEKEE_REAL",
        aliases: &[],
        name_en: "Emami Coin Intrinsic Value",
        name_fa: "ارزش ذاتی سکه امامی",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "coin_blubber",
        symbol: "SEKEE_BUBBLE",
        aliases: &["EMAMI_BUBBLE"],
        name_en: "Emami Coin Bubble",
        name_fa: "حباب سکه امامی",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "sekeb_blubber",
        symbol: "SEKEB_BUBBLE",
        aliases: &[],
        name_en: "Bahar Azadi Coin Bubble",
        name_fa: "حباب سکه بهار آزادی",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "nim_blubber",
        symbol: "NIM_BUBBLE",
        aliases: &[],
        name_en: "Half Coin Bubble",
        name_fa: "حباب نیم سکه",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "rob_blubber",
        symbol: "ROB_BUBBLE",
        aliases: &[],
        name_en: "Quarter Coin Bubble",
        name_fa: "حباب ربع سکه",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "gerami_blubber",
        symbol: "GERAMI_BUBBLE",
        aliases: &[],
        name_en: "Gram Coin Bubble",
        name_fa: "حباب سکه گرمی",
        category: AssetCategory::Coin,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
];

/// 36 empirically verified live TGJU Fiat currencies with exact lot multipliers.
///
/// NOTE: `price_jpy` is the ONLY key on TGJU quoted per 100 units (`rial_per_unit_divisor = 1000`).
pub const FIAT_CATALOG: &[TgjuSpec] = &[
    TgjuSpec {
        key: "price_dollar_rl",
        symbol: "USD",
        aliases: &["DOLLAR"],
        name_en: "US Dollar (Free Market)",
        name_fa: "دلار آمریکا (آزاد)",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "mex_exchange_usd_sell",
        symbol: "USD_MEX",
        aliases: &["USD_CENTER"],
        name_en: "US Dollar (Exchange Center)",
        name_fa: "دلار مرکز مبادله",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_eur",
        symbol: "EUR",
        aliases: &["EURO"],
        name_en: "Euro",
        name_fa: "یورو اروپا",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_aed",
        symbol: "AED",
        aliases: &["DIRHAM"],
        name_en: "UAE Dirham",
        name_fa: "درهم امارات",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_gbp",
        symbol: "GBP",
        aliases: &["POUND"],
        name_en: "British Pound",
        name_fa: "پوند انگلیس",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_try",
        symbol: "TRY",
        aliases: &["LIRA"],
        name_en: "Turkish Lira",
        name_fa: "لیر ترکیه",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_cad",
        symbol: "CAD",
        aliases: &[],
        name_en: "Canadian Dollar",
        name_fa: "دلار کانادا",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_aud",
        symbol: "AUD",
        aliases: &[],
        name_en: "Australian Dollar",
        name_fa: "دلار استرالیا",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_chf",
        symbol: "CHF",
        aliases: &["FRANC"],
        name_en: "Swiss Franc",
        name_fa: "فرانک سوئیس",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_cny",
        symbol: "CNY",
        aliases: &["YUAN"],
        name_en: "Chinese Yuan",
        name_fa: "یوان چین",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_jpy",
        symbol: "JPY",
        aliases: &["YEN"],
        name_en: "Japanese Yen",
        name_fa: "ین ژاپن",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(1000),
        unit_multiplier: 100,
    },
    TgjuSpec {
        key: "price_nzd",
        symbol: "NZD",
        aliases: &[],
        name_en: "New Zealand Dollar",
        name_fa: "دلار نیوزیلند",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_rub",
        symbol: "RUB",
        aliases: &["RUBLE"],
        name_en: "Russian Ruble",
        name_fa: "روبل روسیه",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_iqd",
        symbol: "IQD",
        aliases: &["DINAR"],
        name_en: "Iraqi Dinar",
        name_fa: "دینار عراق",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_kwd",
        symbol: "KWD",
        aliases: &[],
        name_en: "Kuwaiti Dinar",
        name_fa: "دینار کویت",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_qar",
        symbol: "QAR",
        aliases: &[],
        name_en: "Qatari Riyal",
        name_fa: "ریال قطر",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_bhd",
        symbol: "BHD",
        aliases: &[],
        name_en: "Bahraini Dinar",
        name_fa: "دینار بحرین",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_sar",
        symbol: "SAR",
        aliases: &[],
        name_en: "Saudi Riyal",
        name_fa: "ریال عربستان",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_omr",
        symbol: "OMR",
        aliases: &[],
        name_en: "Omani Rial",
        name_fa: "ریال عمان",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_azn",
        symbol: "AZN",
        aliases: &[],
        name_en: "Azerbaijani Manat",
        name_fa: "منات آذربایجان",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_amd",
        symbol: "AMD",
        aliases: &[],
        name_en: "Armenian Dram",
        name_fa: "درام ارمنستان",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_gel",
        symbol: "GEL",
        aliases: &[],
        name_en: "Georgian Lari",
        name_fa: "لاری گرجستان",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_inr",
        symbol: "INR",
        aliases: &[],
        name_en: "Indian Rupee",
        name_fa: "روپیه هند",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_sek",
        symbol: "SEK",
        aliases: &[],
        name_en: "Swedish Krona",
        name_fa: "کرون سوئد",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_nok",
        symbol: "NOK",
        aliases: &[],
        name_en: "Norwegian Krone",
        name_fa: "کرون نروژ",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_dkk",
        symbol: "DKK",
        aliases: &[],
        name_en: "Danish Krone",
        name_fa: "کرون دانمارک",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_hkd",
        symbol: "HKD",
        aliases: &[],
        name_en: "Hong Kong Dollar",
        name_fa: "دلار هنگ‌کنگ",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_sgd",
        symbol: "SGD",
        aliases: &[],
        name_en: "Singapore Dollar",
        name_fa: "دلار سنگاپور",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_myr",
        symbol: "MYR",
        aliases: &[],
        name_en: "Malaysian Ringgit",
        name_fa: "رینگیت مالزی",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_thb",
        symbol: "THB",
        aliases: &[],
        name_en: "Thai Baht",
        name_fa: "بات تایلند",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_pkr",
        symbol: "PKR",
        aliases: &[],
        name_en: "Pakistani Rupee",
        name_fa: "روپیه پاکستان",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_afn",
        symbol: "AFN",
        aliases: &[],
        name_en: "Afghan Afghani",
        name_fa: "افغانی افغانستان",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_krw",
        symbol: "KRW",
        aliases: &[],
        name_en: "South Korean Won",
        name_fa: "وون کره جنوبی",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_kgs",
        symbol: "KGS",
        aliases: &[],
        name_en: "Kyrgyzstani Som",
        name_fa: "سوم قرقیزستان",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_tjs",
        symbol: "TJS",
        aliases: &[],
        name_en: "Tajikistani Somoni",
        name_fa: "سامانی تاجیکستان",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
    TgjuSpec {
        key: "price_tmt",
        symbol: "TMT",
        aliases: &[],
        name_en: "Turkmenistan Manat",
        name_fa: "منات ترکمنستان",
        category: AssetCategory::Fiat,
        rial_per_unit_divisor: Some(10),
        unit_multiplier: 1,
    },
];

/// Resolve any built-in symbol, alias, or TGJU upstream key to its canonical uppercase symbol.
pub fn resolve_builtin_symbol(raw: &str) -> Option<&'static str> {
    let up = raw.trim().to_ascii_uppercase();
    match up.as_str() {
        "IRT" | "TOMAN" | "TMN" => return Some("IRT"),
        "IRR" | "RIAL" | "RLS" => return Some("IRR"),
        "USDT" | "TETHER" => return Some("USDT"),
        _ => {}
    }

    for c in CRYPTO_CATALOG {
        if c.symbol == up || c.aliases.contains(&up.as_str()) {
            return Some(c.symbol);
        }
    }
    for t in GOLD_CATALOG.iter().chain(FIAT_CATALOG.iter()) {
        if t.symbol == up || t.aliases.contains(&up.as_str()) {
            return Some(t.symbol);
        }
    }
    for t in GOLD_CATALOG.iter().chain(FIAT_CATALOG.iter()) {
        if t.key.eq_ignore_ascii_case(&up) {
            return Some(t.symbol);
        }
    }
    None
}

/// Whether a built-in symbol requires a live USDT/IRT anchor for cross-conversion.
pub fn builtin_requires_usdt(symbol: &str) -> bool {
    if symbol == "USDT" {
        return true;
    }
    if CRYPTO_CATALOG
        .iter()
        .any(|c| c.symbol == symbol && c.binance_pair.is_some())
    {
        return true;
    }
    GOLD_CATALOG
        .iter()
        .any(|g| g.symbol == symbol && g.rial_per_unit_divisor.is_none())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_builtin_symbol_prefers_aliases_over_upstream_keys() {
        assert_eq!(resolve_builtin_symbol("SILVER"), Some("SILVER999"));
        assert_eq!(resolve_builtin_symbol("silver"), Some("SILVER999"));
        assert_eq!(resolve_builtin_symbol("XAG"), Some("XAG"));
        assert_eq!(resolve_builtin_symbol("SILVER_OUNCE"), Some("XAG"));
        assert_eq!(resolve_builtin_symbol("price_dollar_rl"), Some("USD"));
        assert_eq!(resolve_builtin_symbol("silver_999"), Some("SILVER999"));
    }

    #[test]
    fn direct_toman_ton_does_not_require_usdt_anchor() {
        assert!(!builtin_requires_usdt("TON"));
        assert!(builtin_requires_usdt("BTC"));
        assert!(builtin_requires_usdt("USDT"));
        assert!(builtin_requires_usdt("XAG"));
        assert!(!builtin_requires_usdt("SILVER999"));
    }
}
