//! Each socket tracks a small group of markets. Check both channels before
//! the session reports full coverage. A gap restarts only that group.
use crate::book::Book;
use crate::models::{OrderbookMessageRow, TradeRow};
use crate::{insert_orderbook_messages, insert_trades};
use chrono::{DateTime, Utc};
use color_eyre::eyre::{eyre, Result, WrapErr};
use diesel::r2d2::{ConnectionManager, Pool};
use diesel::PgConnection;
use futures::{SinkExt, StreamExt};
use lighter_rs_types::orderbook::{OrderBookSideLevels, OrderBookWsMessage};
use lighter_rs_types::trade::Trade;
use lighter_rs_types::trade_ws::TradeWsMessage;
use std::collections::{HashMap, VecDeque};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};

const BATCH_CAPACITY: usize = 128;
const FLUSH_INTERVAL: Duration = Duration::from_secs(1);
/// The server's reverse proxy enforces a read deadline on the
/// client->server direction: confirmed by capturing repeated
/// disconnects at almost exactly 120s after subscribing, each closed
/// normally with a `read tcp ...: i/o timeout` reason naming the
/// proxy's own read of our connection, with zero server-sent `ping`
/// messages observed in between (ruling out the reference Python SDK's
/// `ping`/`pong` JSON exchange as the actual mechanism here -- that
/// code path is defensive, not what this deployment relies on). A
/// client-initiated WS ping frame well under that window keeps the
/// proxy's read timer from firing.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
pub const SUBSCRIBE_SPACING: Duration = Duration::from_millis(320);
const ACK_LIMIT: Duration = Duration::from_secs(15);
const MAX_PENDING: usize = 4;
const IDLE_LIMIT: Duration = Duration::from_secs(70);

struct Subscriptions {
    todo: VecDeque<String>,
    pending: HashMap<String, Instant>,
}

impl Subscriptions {
    fn new(ids: &[i32]) -> Self {
        Self {
            todo: ids
                .iter()
                .flat_map(|id| [format!("order_book/{id}"), format!("trade/{id}")])
                .collect(),
            pending: HashMap::new(),
        }
    }

    fn next(&mut self, now: Instant) -> Result<Option<String>> {
        if let Some((channel, _)) = self
            .pending
            .iter()
            .find(|(_, time)| now.duration_since(**time) >= ACK_LIMIT)
        {
            return Err(eyre!("No subscription reply for {channel}"));
        }
        if self.pending.len() >= MAX_PENDING {
            return Ok(None);
        }
        let Some(channel) = self.todo.pop_front() else {
            return Ok(None);
        };
        self.pending.insert(channel.clone(), now);
        Ok(Some(channel))
    }

    fn acknowledge(&mut self, kind: &str, channel: &str) -> Result<()> {
        let (prefix, id) = channel
            .split_once(':')
            .ok_or_else(|| eyre!("Invalid channel {channel}"))?;
        if kind != prefix || self.pending.remove(&format!("{prefix}/{id}")).is_none() {
            return Err(eyre!(
                "Unexpected subscription reply for {kind} on {channel}"
            ));
        }
        Ok(())
    }

    fn complete(&self) -> bool {
        self.todo.is_empty() && self.pending.is_empty()
    }
}

pub enum WriteMsg {
    Trade(TradeRow),
    Orderbook(OrderbookMessageRow),
}

/// Batches incoming rows and flushes them to Postgres on a capacity or
/// time trigger. Exits the process on a write failure: a silently
/// dropped batch is a correctness bug, not a condition to paper over.
pub async fn writer_task(
    mut rx: mpsc::Receiver<WriteMsg>,
    pool: Pool<ConnectionManager<PgConnection>>,
) {
    let mut batch: Vec<WriteMsg> = Vec::with_capacity(BATCH_CAPACITY);
    let mut ticker = tokio::time::interval(FLUSH_INTERVAL);
    ticker.tick().await; // first tick fires immediately; discard it

    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Some(msg) => {
                        batch.push(msg);
                        if batch.len() >= BATCH_CAPACITY {
                            flush(&mut batch, &pool).await;
                        }
                    }
                    None => {
                        flush(&mut batch, &pool).await;
                        info!("writer_task: channel closed, exiting");
                        return;
                    }
                }
            }
            _ = ticker.tick() => {
                flush(&mut batch, &pool).await;
            }
        }
    }
}

async fn flush(batch: &mut Vec<WriteMsg>, pool: &Pool<ConnectionManager<PgConnection>>) {
    if batch.is_empty() {
        return;
    }
    let drained: Vec<WriteMsg> = std::mem::take(batch);
    let mut trade_rows = Vec::new();
    let mut orderbook_rows = Vec::new();
    for msg in drained {
        match msg {
            WriteMsg::Trade(row) => trade_rows.push(row),
            WriteMsg::Orderbook(row) => orderbook_rows.push(row),
        }
    }

    let pool = pool.clone();
    let result = tokio::task::spawn_blocking(move || -> Result<()> {
        let mut conn = pool.get().wrap_err("getting a pooled connection")?;
        if !trade_rows.is_empty() {
            insert_trades(&trade_rows, &mut conn).wrap_err("inserting trade rows")?;
        }
        if !orderbook_rows.is_empty() {
            insert_orderbook_messages(&orderbook_rows, &mut conn)
                .wrap_err("inserting orderbook rows")?;
        }
        Ok(())
    })
    .await;

    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            error!("writer_task: flush failed, exiting: {e}");
            std::process::exit(1);
        }
        Err(e) => {
            error!("writer_task: flush task panicked, exiting: {e}");
            std::process::exit(1);
        }
    }
}

/// Runs one WS connection end to end: subscribes to every market's
/// `order_book` and `trade` channels, then reads until an error (a
/// nonce gap, a parse failure, or the connection closing) ends the
/// loop. Returns `Err` in every such case -- the caller is expected to
/// reconnect from scratch.
pub async fn run_ws_ingestion(
    ws_url: &str,
    spacing: Duration,
    market_ids: &[i32],
    symbol_cache: &HashMap<i32, i32>,
    snapshot_interval: Duration,
    tx: &mpsc::Sender<WriteMsg>,
) -> Result<()> {
    let (ws_stream, _) = tokio::time::timeout(ACK_LIMIT, tokio_tungstenite::connect_async(ws_url))
        .await
        .wrap_err("WebSocket connection timeout")?
        .wrap_err("connecting to the market-data WebSocket")?;
    info!("connected to the market-data WebSocket");
    let (mut write, mut read) = ws_stream.split();

    let mut subscriptions = Subscriptions::new(market_ids);
    let mut pace = tokio::time::interval(spacing);
    pace.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_frame = Instant::now();

    // Fresh on every reconnect: a gap detected against a nonce from a
    // previous connection would be meaningless, since the server just
    // sent a brand-new snapshot for every market.
    let mut markets: HashMap<i32, MarketBook> = HashMap::new();

    let mut snapshot_timer = tokio::time::interval(snapshot_interval);
    snapshot_timer.tick().await; // first tick fires immediately; discard it

    let mut keepalive = tokio::time::interval(KEEPALIVE_INTERVAL);
    keepalive.tick().await; // first tick fires immediately; discard it

    snapshot_timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    keepalive.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = pace.tick(), if !subscriptions.complete() => {
                if let Some(channel) = subscriptions.next(Instant::now())? {
                    let sub = serde_json::json!({"type":"subscribe","channel":channel});
                    write.send(Message::Text(sub.to_string())).await.wrap_err("send subscription")?;
                }
            }
            _ = tokio::time::sleep_until(last_frame+IDLE_LIMIT) => {
                return Err(eyre!("No frames for {} seconds", IDLE_LIMIT.as_secs()));
            }
            frame = read.next() => {
                let Some(frame) = frame else {
                    return Err(eyre!("ws stream ended"));
                };
                let frame = frame.wrap_err("ws read error")?;
                last_frame = Instant::now();
                let text = match frame {
                    Message::Text(t) => t,
                    Message::Close(reason) => return Err(eyre!("ws closed by server: {reason:?}")),
                    _ => continue,
                };

                let value: serde_json::Value = serde_json::from_str(&text)
                    .wrap_err_with(|| format!("parsing ws frame: {text}"))?;
                let ty = value.get("type").and_then(|v| v.as_str()).unwrap_or("");

                // Errors need not carry a `type`; a failed subscription must be visible.
                if let Some(err) = value.get("error") {
                    return Err(eyre!("WebSocket server error: {err}"));
                }
                let ack = ty.strip_prefix("subscribed/");
                let subscribed = ack.is_some();
                if let Some(kind) = ack {
                    let channel = value["channel"].as_str().ok_or_else(|| eyre!("Missing channel"))?;
                    subscriptions.acknowledge(kind,channel)?;
                }
                if matches!(ty, "subscribed/order_book" | "update/order_book") {
                    handle_orderbook_frame(value, symbol_cache, &mut markets, tx).await?;
                } else if matches!(ty,"subscribed/trade" | "update/trade") {
                    handle_trade_frame(value, symbol_cache, tx).await?;
                } else if ty == "ping" {
                    // Defensive: matches the reference Python SDK's
                    // `WsClient.on_message` ping/pong handling, though
                    // this deployment was never observed to send one --
                    // see KEEPALIVE_INTERVAL for the mechanism that
                    // actually keeps the connection alive.
                    write
                        .send(Message::Text(serde_json::json!({"type": "pong"}).to_string()))
                        .await
                        .wrap_err("sending pong")?;
                } else {
                    debug!("unhandled ws frame type {ty:?}: {text}");
                }
                if subscribed && subscriptions.complete() {
                    info!(markets=market_ids.len(), first_market=market_ids[0], "All book and trade channels confirmed");
                }
            }
            _ = snapshot_timer.tick() => {
                write_periodic_snapshots(&markets, symbol_cache, tx).await?;
            }
            _ = keepalive.tick() => {
                write.send(Message::Ping(Vec::new())).await.wrap_err("sending keepalive ping")?;
            }
        }
    }
}

/// The book, nonce and source timestamp of one market in the current connection.
pub struct MarketBook {
    pub nonce: i64,
    pub source_time: Option<DateTime<Utc>>,
    pub book: Book,
}

/// Writes one `snapshot` row for each market with a book, from the book
/// after the last applied message. Preserve that message's source time so a
/// timer cannot refresh stale data or move a time cursor past a later delta.
async fn write_periodic_snapshots(
    markets: &HashMap<i32, MarketBook>,
    symbol_cache: &HashMap<i32, i32>,
    tx: &mpsc::Sender<WriteMsg>,
) -> Result<()> {
    for (market_id, market) in markets {
        let symbol = *symbol_cache
            .get(market_id)
            .ok_or_else(|| eyre!("book for unknown market_id {market_id}"))?;
        if market.source_time.is_none() {
            continue;
        }
        let row = book_snapshot_row(symbol, market)?;
        tx.send(WriteMsg::Orderbook(row))
            .await
            .map_err(|_| eyre!("writer_task channel closed"))?;
    }
    debug!("wrote periodic snapshots for {} markets", markets.len());
    Ok(())
}

pub fn book_snapshot_row(symbol: i32, market: &MarketBook) -> Result<OrderbookMessageRow> {
    Ok(OrderbookMessageRow {
        time: market
            .source_time
            .ok_or_else(|| eyre!("No exchange time for symbol {symbol}"))?,
        symbol,
        message_type: "snapshot".to_string(),
        sequence: Some(market.nonce),
        bids: serde_json::to_value(market.book.bids()).wrap_err("serializing bids")?,
        asks: serde_json::to_value(market.book.asks()).wrap_err("serializing asks")?,
        begin_nonce: None,
    })
}

async fn handle_orderbook_frame(
    value: serde_json::Value,
    symbol_cache: &HashMap<i32, i32>,
    markets: &mut HashMap<i32, MarketBook>,
    tx: &mpsc::Sender<WriteMsg>,
) -> Result<()> {
    let parsed: OrderBookWsMessage =
        serde_json::from_value(value).wrap_err("deserializing order_book message")?;
    let market_id = parsed
        .market_id()
        .ok_or_else(|| eyre!("order_book message missing a parseable market_id"))?;
    let Some(&symbol) = symbol_cache.get(&market_id) else {
        warn!("order_book message for unknown market_id {market_id}, skipping");
        return Ok(());
    };

    let Some(row) = apply_orderbook_message(symbol, market_id, parsed, markets)? else {
        info!(market_id, "Empty book. No exchange update yet.");
        return Ok(());
    };
    tx.send(WriteMsg::Orderbook(row))
        .await
        .map_err(|_| eyre!("writer_task channel closed"))
}

/// Applies one order_book message to the market's book and returns the row
/// to store. A snapshot replaces the book. A delta must continue the nonce
/// chain, or the call fails.
pub fn apply_orderbook_message(
    symbol: i32,
    market_id: i32,
    message: OrderBookWsMessage,
    markets: &mut HashMap<i32, MarketBook>,
) -> Result<Option<OrderbookMessageRow>> {
    match message {
        OrderBookWsMessage::Subscribed {
            last_updated_at,
            order_book,
            ..
        } => {
            // A never-used market has no exchange timestamp. Keep its zero
            // nonce in memory and wait for its first real update.
            if last_updated_at.is_none()
                && (order_book.nonce != 0
                    || order_book.begin_nonce != 0
                    || !order_book.asks.is_empty()
                    || !order_book.bids.is_empty())
            {
                return Err(eyre!("Missing timestamp for market {market_id}"));
            }
            let source_time = last_updated_at.map(micros_to_datetime).transpose()?;
            let book = Book::from_snapshot(&order_book.bids, &order_book.asks)
                .wrap_err_with(|| format!("building book for market_id {market_id}"))?;
            markets.insert(
                market_id,
                MarketBook {
                    nonce: order_book.nonce,
                    source_time,
                    book,
                },
            );
            last_updated_at
                .map(|time| orderbook_row(symbol, "snapshot", None, time, &order_book))
                .transpose()
        }
        OrderBookWsMessage::Update {
            last_updated_at,
            order_book,
            ..
        } => {
            let Some(market) = markets.get_mut(&market_id) else {
                return Err(eyre!(
                    "order_book delta arrived before snapshot for market_id {market_id}"
                ));
            };
            if order_book.begin_nonce != market.nonce {
                return Err(eyre!(
                    "order_book gap for market_id {market_id}: begin_nonce {} != last nonce {}",
                    order_book.begin_nonce,
                    market.nonce
                ));
            }
            let source_time = micros_to_datetime(last_updated_at)?;
            if market
                .source_time
                .is_some_and(|previous| source_time < previous)
            {
                return Err(eyre!(
                    "order_book source time moved backwards for market_id {market_id}"
                ));
            }
            market
                .book
                .apply_delta(&order_book.bids, &order_book.asks)
                .wrap_err_with(|| format!("applying delta for market_id {market_id}"))?;
            market.nonce = order_book.nonce;
            if market.source_time.replace(source_time).is_none() {
                return book_snapshot_row(symbol, market).map(Some);
            }
            orderbook_row(
                symbol,
                "delta",
                Some(order_book.begin_nonce),
                last_updated_at,
                &order_book,
            )
            .map(Some)
        }
    }
}

fn orderbook_row(
    symbol: i32,
    message_type: &str,
    begin_nonce: Option<i64>,
    last_updated_at: i64,
    order_book: &OrderBookSideLevels,
) -> Result<OrderbookMessageRow> {
    Ok(OrderbookMessageRow {
        time: micros_to_datetime(last_updated_at)?,
        symbol,
        message_type: message_type.to_string(),
        sequence: Some(order_book.nonce),
        bids: serde_json::to_value(&order_book.bids).wrap_err("serializing bids")?,
        asks: serde_json::to_value(&order_book.asks).wrap_err("serializing asks")?,
        begin_nonce,
    })
}

async fn handle_trade_frame(
    value: serde_json::Value,
    symbol_cache: &HashMap<i32, i32>,
    tx: &mpsc::Sender<WriteMsg>,
) -> Result<()> {
    let parsed: TradeWsMessage =
        serde_json::from_value(value).wrap_err("deserializing trade message")?;
    let market_id = parsed
        .market_id()
        .ok_or_else(|| eyre!("trade message missing a parseable market_id"))?;
    let Some(&symbol) = symbol_cache.get(&market_id) else {
        warn!("trade message for unknown market_id {market_id}, skipping");
        return Ok(());
    };

    let (trades, liquidation_trades) = match &parsed {
        TradeWsMessage::Subscribed {
            trades,
            liquidation_trades,
            ..
        }
        | TradeWsMessage::Update {
            trades,
            liquidation_trades,
            ..
        } => (trades, liquidation_trades),
    };

    for trade in trades.iter().chain(liquidation_trades.iter()) {
        let row = trade_row(trade, symbol)?;
        tx.send(WriteMsg::Trade(row))
            .await
            .map_err(|_| eyre!("writer_task channel closed"))?;
    }
    Ok(())
}

fn trade_row(trade: &Trade, symbol: i32) -> Result<TradeRow> {
    Ok(TradeRow {
        time: millis_to_datetime(trade.timestamp)?,
        symbol,
        lighter_trade_id: trade.trade_id,
        price: trade
            .price
            .parse()
            .wrap_err_with(|| format!("parsing trade price {:?}", trade.price))?,
        size: trade
            .size
            .parse()
            .wrap_err_with(|| format!("parsing trade size {:?}", trade.size))?,
        is_maker_ask: trade.is_maker_ask,
        trade_type: trade.trade_type.clone(),
    })
}

fn micros_to_datetime(micros: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| eyre!("invalid timestamp (unix micros): {micros}"))
}

fn millis_to_datetime(millis: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp_millis(millis)
        .ok_or_else(|| eyre!("invalid timestamp (unix millis): {millis}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(json: &str) -> OrderBookWsMessage {
        serde_json::from_str(json).unwrap()
    }

    fn snapshot(nonce: i64, bids: &str, asks: &str) -> OrderBookWsMessage {
        msg(&format!(
            r#"{{"type":"subscribed/order_book","channel":"order_book:7","offset":1,"last_updated_at":1790015233367788,"order_book":{{"code":0,"offset":1,"nonce":{nonce},"begin_nonce":0,"asks":{asks},"bids":{bids}}}}}"#
        ))
    }

    fn delta(begin: i64, nonce: i64, bids: &str, asks: &str) -> OrderBookWsMessage {
        msg(&format!(
            r#"{{"type":"update/order_book","channel":"order_book:7","offset":2,"last_updated_at":1790015233367999,"order_book":{{"code":0,"offset":2,"nonce":{nonce},"begin_nonce":{begin},"asks":{asks},"bids":{bids}}}}}"#
        ))
    }

    #[test]
    fn rows_store_begin_nonce_and_snapshot_equals_book_after_last_delta() {
        let mut markets = HashMap::new();
        let snap = apply_orderbook_message(
            3,
            7,
            snapshot(
                10,
                r#"[{"price":"217.71","size":"1.0000"},{"price":"217.69","size":"1"}]"#,
                r#"[{"price":"217.80","size":"2"}]"#,
            ),
            &mut markets,
        )
        .unwrap()
        .unwrap();
        assert_eq!(snap.begin_nonce, None);
        assert_eq!(snap.sequence, Some(10));
        assert_eq!(book_snapshot_row(3, &markets[&7]).unwrap().time, snap.time);

        let d = apply_orderbook_message(
            3,
            7,
            delta(
                10,
                15,
                r#"[{"price":"217.71","size":"0.0000"},{"price":"217.70","size":"0.0460"}]"#,
                r#"[{"price":"217.80","size":"0"},{"price":"217.85","size":"4"}]"#,
            ),
            &mut markets,
        )
        .unwrap()
        .unwrap();
        assert_eq!(d.message_type, "delta");
        assert_eq!(d.begin_nonce, Some(10));
        assert_eq!(d.sequence, Some(15));

        let periodic = book_snapshot_row(3, &markets[&7]).unwrap();
        assert_eq!(periodic.time, d.time);
        assert_eq!(book_snapshot_row(3, &markets[&7]).unwrap().time, d.time);
        assert_eq!(periodic.message_type, "snapshot");
        assert_eq!(periodic.sequence, Some(15));
        assert_eq!(periodic.begin_nonce, None);
        assert_eq!(
            periodic.bids,
            serde_json::json!([{"price":"217.70","size":"0.0460"},{"price":"217.69","size":"1"}])
        );
        assert_eq!(
            periodic.asks,
            serde_json::json!([{"price":"217.85","size":"4"}])
        );

        // A later nonce may have the same source timestamp. A periodic row
        // must not advance a reader beyond that update or refresh its age.
        let next = apply_orderbook_message(
            3,
            7,
            delta(15, 16, r#"[{"price":"217.70","size":"0"}]"#, "[]"),
            &mut markets,
        )
        .unwrap()
        .unwrap();
        assert_eq!(next.time, periodic.time);
        assert_eq!(next.begin_nonce, periodic.sequence);
        let latest = book_snapshot_row(3, &markets[&7]).unwrap();
        assert_eq!(latest.time, next.time);
        assert_eq!(latest.sequence, Some(16));
        assert_eq!(
            latest.bids,
            serde_json::json!([{"price":"217.69","size":"1"}])
        );
    }

    #[test]
    fn both_channels_need_a_reply_and_a_silent_trade_expires() {
        let mut subs = Subscriptions::new(&[7]);
        let now = Instant::now();
        assert_eq!(subs.next(now).unwrap().as_deref(), Some("order_book/7"));
        assert_eq!(subs.next(now).unwrap().as_deref(), Some("trade/7"));
        assert!(subs.acknowledge("trade", "order_book:7").is_err());
        subs.acknowledge("order_book", "order_book:7").unwrap();
        assert!(!subs.complete());
        assert!(subs.next(now + ACK_LIMIT).is_err());
        subs.acknowledge("trade", "trade:7").unwrap();
        assert!(subs.complete());
    }

    #[test]
    fn subscription_window_limits_unconfirmed_requests() {
        let mut subs = Subscriptions::new(&[1, 2, 3, 4, 5]);
        let now = Instant::now();
        for _ in 0..MAX_PENDING {
            assert!(subs.next(now).unwrap().is_some());
        }
        assert_eq!(subs.next(now).unwrap(), None);
        subs.acknowledge("trade", "trade:1").unwrap();
        assert!(subs.next(now).unwrap().is_some());
    }

    #[test]
    fn gap_fails_and_leaves_the_book_unchanged() {
        let mut markets = HashMap::new();
        apply_orderbook_message(
            3,
            7,
            snapshot(10, r#"[{"price":"1","size":"1"}]"#, "[]"),
            &mut markets,
        )
        .unwrap();
        let err = apply_orderbook_message(
            3,
            7,
            delta(11, 12, r#"[{"price":"1","size":"0"}]"#, "[]"),
            &mut markets,
        );
        assert!(err.is_err());
        assert_eq!(markets[&7].nonce, 10);
        assert_eq!(markets[&7].book.bids().len(), 1);

        let before = book_snapshot_row(3, &markets[&7]).unwrap();
        let mut regressing = delta(10, 11, r#"[{"price":"1","size":"0"}]"#, "[]");
        if let OrderBookWsMessage::Update {
            last_updated_at, ..
        } = &mut regressing
        {
            *last_updated_at = before.time.timestamp_micros() - 1;
        }
        let err = apply_orderbook_message(3, 7, regressing, &mut markets).unwrap_err();
        assert!(err.to_string().contains("source time moved backwards"));
        let after = book_snapshot_row(3, &markets[&7]).unwrap();
        assert_eq!(after.time, before.time);
        assert_eq!(after.sequence, before.sequence);
        assert_eq!(after.bids, before.bids);
        assert_eq!(after.asks, before.asks);
    }

    #[test]
    fn empty_market_waits_for_the_first_timed_update() {
        let raw = r#"{"channel":"order_book:7","offset":1,"order_book":{"code":0,"asks":[],"bids":[],"offset":1,"nonce":0,"last_updated_at":0,"begin_nonce":0},"timestamp":1798591362336,"type":"subscribed/order_book"}"#;
        let mut markets = HashMap::new();
        let bad = raw.replace("\"nonce\":0", "\"nonce\":1");
        assert!(apply_orderbook_message(3, 7, msg(&bad), &mut markets).is_err());
        assert!(apply_orderbook_message(3, 7, msg(raw), &mut markets)
            .unwrap()
            .is_none());
        assert!(book_snapshot_row(3, &markets[&7]).is_err());
        let first = apply_orderbook_message(
            3,
            7,
            delta(0, 1, r#"[{"price":"1","size":"2"}]"#, "[]"),
            &mut markets,
        )
        .unwrap()
        .unwrap();
        assert_eq!(first.message_type, "snapshot");
        assert_eq!(first.begin_nonce, None);
        assert_eq!(first.sequence, Some(1));
        assert_eq!(first.time.timestamp_micros(), 1790015233367999);
        assert_eq!(first.bids[0]["size"], "2");
    }

    #[test]
    fn delta_before_snapshot_fails() {
        let mut markets = HashMap::new();
        assert!(apply_orderbook_message(3, 7, delta(0, 1, "[]", "[]"), &mut markets).is_err());
    }
}
