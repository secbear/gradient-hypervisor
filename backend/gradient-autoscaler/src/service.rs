use crate::config::Connection;
use crate::gradient::GradientClient;
use crate::kinds::{Kind, apply_learned};
use crate::launcher::Launcher;
use crate::state::State;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;
use url::Url;

pub struct ConnectionService {
    pub conn: Connection,
    pub public_url: Url,
    pub gradient: GradientClient,
    pub launcher: Launcher,
    pub state: State,
    pub wake: Notify,
    stopping: AtomicBool,
    discovered_kinds: RwLock<Vec<Kind>>,
}

impl ConnectionService {
    pub fn new(
        conn: Connection,
        public_url: Url,
        gradient: GradientClient,
        launcher: Launcher,
        state: State,
    ) -> ConnectionService {
        let discovered_kinds = RwLock::new(launcher.initial_kinds());
        ConnectionService {
            conn,
            public_url,
            gradient,
            launcher,
            state,
            wake: Notify::new(),
            stopping: AtomicBool::new(false),
            discovered_kinds,
        }
    }

    pub fn stop_launching(&self) {
        self.stopping.store(true, Ordering::Relaxed);
    }

    pub(crate) fn accepting_launches(&self) -> bool {
        !self.stopping.load(Ordering::Relaxed)
    }

    pub fn endpoint(&self, kind: &str) -> String {
        let base = self.public_url.as_str().trim_end_matches('/');
        format!("{base}/c/{}/{kind}", self.conn.name)
    }

    pub fn set_kinds(&self, kinds: Vec<Kind>) {
        *self.discovered_kinds.write().expect("kinds lock") = kinds;
    }

    pub async fn kinds(&self) -> anyhow::Result<Vec<Kind>> {
        let mut kinds = self.discovered_kinds.read().expect("kinds lock").clone();
        let labels: Vec<String> = kinds.iter().map(|kind| kind.label.clone()).collect();
        for label in labels {
            if let Some(profile) = self.state.profile(&self.conn.name, &label).await? {
                apply_learned(&mut kinds, &label, profile);
            }
        }

        Ok(kinds)
    }
}
