//! Tests pool retries against a scripted PostgreSQL startup server.

#![cfg(feature = "_rt-tokio")]

use std::collections::BTreeMap;
use std::fmt;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::{join, select, Either};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

const LIMIT: &str = "53300";
const STARTING: &str = "57P03";
const LIMIT_MESSAGE: &str = "too many connections for role";
const STARTING_MESSAGE: &str = "the database system is starting up";

#[derive(Default)]
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_str(field, &format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }
}

#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<Fields>>>);

impl Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event()
            && *metadata.level() == Level::WARN
            && metadata.target() == "sqlx_core::pool::inner"
    }

    fn event(&self, event: &Event<'_>) {
        if self.enabled(event.metadata()) {
            let mut fields = Fields::default();
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields);
        }
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        unreachable!("only events are enabled")
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

impl Warnings {
    fn assert_events(&self, expected: &[(&str, &str)]) {
        let events = std::mem::take(&mut *self.0.lock().unwrap());
        assert_eq!(events.len(), expected.len(), "unexpected warning count");
        for (fields, &(sqlstate, server_message)) in events.into_iter().zip(expected) {
            assert_eq!(
                fields.0,
                BTreeMap::from([
                    (
                        "message".into(),
                        "retrying connection after a transient database error".into(),
                    ),
                    ("sqlstate".into(), sqlstate.into()),
                    ("server_message".into(), server_message.into()),
                ])
            );
        }
    }
}

async fn accept_startup(listener: &TcpListener) -> TcpStream {
    let (mut stream, _) = listener.accept().await.unwrap();
    let len = stream.read_u32().await.unwrap();
    assert!((8..=10_000).contains(&len));
    assert_eq!(stream.read_u32().await.unwrap(), 196_608); // Protocol 3.0.
    let mut params = vec![0; usize::try_from(len - 8).unwrap()];
    stream.read_exact(&mut params).await.unwrap();
    stream
}

async fn refuse(listener: &TcpListener, sqlstate: &str, message: &str) {
    let mut stream = accept_startup(listener).await;
    let fields = format!("SFATAL\0C{sqlstate}\0M{message}\0\0");
    stream.write_u8(b'E').await.unwrap();
    let len = u32::try_from(fields.len() + 4).unwrap();
    stream.write_u32(len).await.unwrap();
    stream.write_all(fields.as_bytes()).await.unwrap();
}

#[test]
fn pool_warns_when_transient_connect_sqlstate_changes() {
    let warnings = Warnings::default();
    let _subscriber = tracing::subscriber::set_default(warnings.clone());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let options = PgConnectOptions::new_without_pgpass()
                .host("127.0.0.1")
                .hostaddr(addr.ip())
                .port(addr.port())
                .username("pool_test")
                .database("pool_test")
                .ssl_mode(PgSslMode::Disable);
            let pool = PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(Duration::from_secs(2))
                .connect_lazy_with(options.clone());

            let mut refusals = 0;
            let result = {
                let server = async {
                    loop {
                        refuse(&listener, LIMIT, LIMIT_MESSAGE).await;
                        refusals += 1;
                    }
                };
                match select(pin!(pool.acquire()), pin!(server)).await {
                    Either::Left((result, _)) => result,
                    Either::Right(_) => unreachable!("the server keeps refusing connections"),
                }
            };
            assert!(refusals >= 3, "expected repeated connection refusals");
            assert!(matches!(result, Err(Error::PoolTimedOut)), "{result:?}");
            warnings.assert_events(&[(LIMIT, LIMIT_MESSAGE)]);

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            pool.set_connect_options(options.port(listener.local_addr().unwrap().port()));
            let server = async {
                for (sqlstate, message) in [
                    (LIMIT, LIMIT_MESSAGE),
                    (LIMIT, LIMIT_MESSAGE),
                    (STARTING, STARTING_MESSAGE),
                    (STARTING, STARTING_MESSAGE),
                    (LIMIT, LIMIT_MESSAGE),
                ] {
                    refuse(&listener, sqlstate, message).await;
                }
                let mut stream = accept_startup(&listener).await;
                // AuthenticationOk, then ReadyForQuery with idle status.
                stream
                    .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                    .await
                    .unwrap();
            };
            let (result, served) = join(
                pool.acquire(),
                tokio::time::timeout(Duration::from_secs(5), server),
            )
            .await;
            served.unwrap();
            drop(result.unwrap().detach());
            warnings.assert_events(&[
                (LIMIT, LIMIT_MESSAGE),
                (STARTING, STARTING_MESSAGE),
                (LIMIT, LIMIT_MESSAGE),
            ]);
        });
}
