//! Lighter (Robinhood Chain) market-data ingestor.
//!
//! Symbol sync (`/api/v1/orderBooks` -> `symbols` table) runs once at
//! startup, then WebSocket ingestion runs for every perp and spot market.
use chrono::{DateTime, Utc};
use clap::{Parser, Subcommand};
use color_eyre::eyre::{eyre, Result, WrapErr};
use diesel::{Connection, PgConnection};
use lighter_rs_types::OrderBooksResponse;
use lighter_timescaledb_rs::funding;
use lighter_timescaledb_rs::ws::{self, WriteMsg};
use mimalloc::MiMalloc;
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{error, info};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

const RECONNECT_DELAY: Duration = Duration::from_millis(2000);
const WRITE_CHANNEL_CAPACITY: usize = 1024;

#[derive(Parser, Debug)]
struct IngestorConfig {
    #[command(subcommand)]
    command: Option<Command>,
    /// Lighter REST API base URL. Defaults to Robinhood Chain; pass
    /// https://testnet.zklighter.elliot.ai for the zkLighter testnet.
    #[arg(
        long,
        env = "LIGHTER_API_URL",
        default_value = "https://api.rh.lighter.xyz"
    )]
    api_url: String,

    /// Lighter WS stream base URL. Defaults to Robinhood Chain, read-only mode.
    #[arg(
        long,
        env = "LIGHTER_WS_URL",
        default_value = "wss://api.rh.lighter.xyz/stream?readonly=true"
    )]
    ws_url: String,

    /// Seconds between settled-funding polls. Required when no subcommand runs.
    #[arg(
        long,
        env = "LIGHTER_FUNDING_POLL_INTERVAL_SECS",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    funding_poll_interval_secs: Option<u64>,

    /// First settlement to collect for a market with no stored funding, in RFC 3339 (UTC).
    /// Required when no subcommand runs.
    #[arg(long, env = "LIGHTER_FUNDING_BACKFILL_START")]
    funding_backfill_start: Option<DateTime<Utc>>,

    /// Seconds between periodic order-book snapshot rows for each market.
    /// Required when no subcommand runs.
    #[arg(
        long,
        env = "LIGHTER_ORDERBOOK_SNAPSHOT_INTERVAL_SECS",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    orderbook_snapshot_interval_secs: Option<u64>,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Export stored market data as Parquet files.
    Export {
        /// Output directory for the Parquet files.
        #[arg(long)]
        output_dir: PathBuf,
        /// Export only these ticker names. Repeat this option for each ticker.
        #[arg(long = "symbol")]
        symbols: Vec<String>,
        /// Export trades, order books, or both.
        #[arg(long, value_enum, default_value = "both")]
        dataset: ExportDataset,
        /// Export only rows from the last N hours. Omit this option to export all rows.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        hours: Option<u32>,
        /// Fail when an output Parquet file already exists. By default, existing files are replaced.
        #[arg(long)]
        no_overwrite: bool,
    },
}

#[derive(clap::ValueEnum, Clone, Debug)]
enum ExportDataset {
    Trades,
    Orderbooks,
    Both,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    dotenv::dotenv().ok();
    color_eyre::install()?;

    let database_url = std::env::var("DATABASE_URL").wrap_err("DATABASE_URL must be set")?;
    let args = IngestorConfig::parse();

    if let Some(Command::Export {
        output_dir,
        symbols,
        dataset,
        hours,
        no_overwrite,
    }) = args.command
    {
        return tokio::task::spawn_blocking(move || {
            lighter_timescaledb_rs::export::export_parquet(
                &database_url,
                &output_dir,
                &symbols,
                hours,
                matches!(dataset, ExportDataset::Trades | ExportDataset::Both),
                matches!(dataset, ExportDataset::Orderbooks | ExportDataset::Both),
                !no_overwrite,
            )
        })
        .await
        .wrap_err("waiting for Parquet export")?;
    }

    let (Some(poll_interval_secs), Some(backfill_start), Some(snapshot_interval_secs)) = (
        args.funding_poll_interval_secs,
        args.funding_backfill_start,
        args.orderbook_snapshot_interval_secs,
    ) else {
        return Err(eyre!(
            "LIGHTER_FUNDING_POLL_INTERVAL_SECS, LIGHTER_FUNDING_BACKFILL_START and LIGHTER_ORDERBOOK_SNAPSHOT_INTERVAL_SECS must be set"
        ));
    };
    let snapshot_interval = Duration::from_secs(snapshot_interval_secs);

    let mut conn = lighter_timescaledb_rs::establish_postgres_connection(&database_url)
        .wrap_err("connecting to postgres")?;

    let active_market_ids = sync_symbols(&args.api_url, &mut conn).await?;

    let symbol_cache =
        lighter_timescaledb_rs::load_symbol_cache(&mut conn).wrap_err("loading symbol cache")?;
    let market_ids: Vec<i32> = active_market_ids;
    info!("loaded {} markets for WS ingestion", market_ids.len());

    let perp_markets =
        lighter_timescaledb_rs::load_perp_markets(&mut conn).wrap_err("loading perp markets")?;

    let pool = lighter_timescaledb_rs::establish_postgres_connection_pool(&database_url)
        .wrap_err("establishing connection pool")?;
    let (tx, rx) = mpsc::channel::<WriteMsg>(WRITE_CHANNEL_CAPACITY);
    tokio::spawn(ws::writer_task(rx, pool.clone()));

    let funding_api_url = args.api_url.clone();
    tokio::spawn(async move {
        let result = funding::run_funding_poller(
            funding_api_url,
            perp_markets,
            pool,
            backfill_start,
            Duration::from_secs(poll_interval_secs),
        )
        .await;
        if let Err(e) = result {
            error!(error = ?e, "funding poller failed; exiting");
            std::process::exit(1);
        }
    });

    loop {
        if let Err(e) = ws::run_ws_ingestion(
            &args.ws_url,
            &market_ids,
            &symbol_cache,
            snapshot_interval,
            &tx,
        )
        .await
        {
            error!(
                error = ?e,
                reconnect_delay_ms = RECONNECT_DELAY.as_millis(),
                "WebSocket session failed; reconnecting"
            );
            tokio::time::sleep(RECONNECT_DELAY).await;
        }
    }
}

/// Fetches every market from `/api/v1/orderBooks` and upserts it into the
/// `symbols` table, keyed by Lighter's own `market_id`.
async fn sync_symbols(api_url: &str, conn: &mut PgConnection) -> Result<Vec<i32>> {
    let http = reqwest::Client::new();
    let resp: OrderBooksResponse = http
        .get(format!("{api_url}/api/v1/orderBooks"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    if resp.code != 200 {
        return Err(eyre!("orderBooks returned code {}", resp.code));
    }
    if resp.order_books.is_empty() {
        return Err(eyre!("orderBooks returned no markets"));
    }

    if let Some(market) = resp
        .order_books
        .iter()
        .find(|market| !matches!(market.market_type.as_str(), "perp" | "spot"))
    {
        return Err(eyre!(
            "unsupported market type {:?} for market_id {}",
            market.market_type,
            market.market_id
        ));
    }

    conn.transaction::<_, color_eyre::eyre::Report, _>(|conn| {
        for market in &resp.order_books {
            let id = lighter_timescaledb_rs::upsert_symbol(
                &market.symbol,
                &market.market_type,
                market.market_id,
                conn,
            )?;
            info!(
                "synced {} market {} (lighter market_id={}, db id={id})",
                market.market_type, market.symbol, market.market_id
            );
        }
        Ok(())
    })?;

    info!("synced {} markets from {api_url}", resp.order_books.len());
    // The orderBooks endpoint lists only the markets that are live now. Use
    // its market ids for the WS subscriptions, not every row in the symbols
    // table, so a delisted market that is still in the database is not
    // resubscribed on every reconnect.
    Ok(resp
        .order_books
        .iter()
        .map(|market| market.market_id)
        .collect())
}
