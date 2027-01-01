use anyhow::Result;
use postgres_native_tls::MakeTlsConnector;
use std::{
    future::poll_fn,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};
use tokio_postgres::{AsyncMessage, Config};

pub struct Notifications {
    pub ready: AtomicBool,
    pub changes: watch::Sender<()>,
}

impl Notifications {
    pub fn start(config: Config, tls: MakeTlsConnector, app: String) -> Arc<Self> {
        let listener = Arc::new(Self {
            ready: AtomicBool::new(false),
            changes: watch::channel(()).0,
        });
        let task = listener.clone();
        tokio::spawn(async move {
            let mut delay = 1;
            loop {
                if task.listen(&config, &tls, &app).await.is_err() {
                    eprintln!(r#"{{"event":"notification_connection_lost"}}"#);
                }
                if task.ready.swap(false, Relaxed) {
                    delay = 1
                }
                sleep(Duration::from_secs(delay)).await;
                delay = (delay * 2).min(30);
            }
        });
        listener
    }
    async fn listen(&self, config: &Config, tls: &MakeTlsConnector, app: &str) -> Result<()> {
        let (client, mut connection) =
            timeout(Duration::from_secs(10), config.connect(tls.clone())).await??;
        let monitor = async {
            timeout(
                Duration::from_secs(10),
                client.batch_execute("LISTEN drift_changes"),
            )
            .await??;
            self.ready.store(true, Relaxed);
            self.changes.send_replace(());
            loop {
                sleep(Duration::from_secs(15)).await;
                timeout(Duration::from_secs(5), client.simple_query("SELECT 1")).await??;
            }
        };
        let receive = async {
            while let Some(message) = poll_fn(|cx| connection.poll_message(cx)).await {
                if let AsyncMessage::Notification(hint) = message?
                    && hint.channel() == "drift_changes"
                    && hint.payload() == app
                {
                    self.changes.send_replace(());
                }
            }
            anyhow::bail!("notification connection closed")
        };
        tokio::select! {result=monitor=>result,result=receive=>result}
    }
}
