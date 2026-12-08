#![forbid(unsafe_code)]
//! Binary entrypoint for `usdtapi`.

#[tokio::main]
async fn main() {
    println!("usdtapi v{} bootstrap", usdtapi::VERSION);
}
