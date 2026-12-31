pub mod api;
pub mod clap;
mod database;
mod service;
mod utils;

// Not async due to services() being used in many closures, and async closures are not stable as of writing
// This is the case for every other occurrence of sync Mutex/RwLock, except for database related ones, where
// the current maintainer (Timo) has asked to not modify those
use std::{
    collections::BTreeSet,
    sync::{LazyLock, RwLock},
};

pub use api::ruma_wrapper::{Ruma, RumaResponse};
pub use conduit_config::Config;
pub use database::KeyValueDatabase;
use ruma::api::{MatrixVersion, SupportedVersions};
pub use service::{Services, pdu::PduEvent};
pub use utils::error::{Error, Result};

pub static SERVICES: RwLock<Option<&'static Services>> = RwLock::new(None);
pub static SUPPORTED_VERSIONS: LazyLock<SupportedVersions> = LazyLock::new(|| SupportedVersions {
    versions: BTreeSet::from_iter([MatrixVersion::V1_13]),
    features: BTreeSet::new(),
});

pub fn services() -> &'static Services {
    SERVICES
        .read()
        .unwrap()
        .expect("SERVICES should be initialized when this is called")
}

/// 测试辅助：在当前进程中仅初始化一次真实的临时 SQLite 数据库与全局服务。
#[cfg(all(test, feature = "sqlite"))]
pub(crate) mod test_utils {
    use std::sync::atomic::{AtomicU64, Ordering};

    use tokio::sync::OnceCell;

    static SERVICES_INIT: OnceCell<()> = OnceCell::const_new();
    static TEST_DB_COUNTER: AtomicU64 = AtomicU64::new(0);

    pub(crate) async fn ensure_test_services() {
        SERVICES_INIT
            .get_or_init(|| async {
                let suffix = TEST_DB_COUNTER.fetch_add(1, Ordering::SeqCst);
                let path = std::env::temp_dir().join(format!(
                    "conduit-unit-tests-{}-{}",
                    std::process::id(),
                    suffix
                ));
                std::fs::create_dir_all(&path).expect("create test database directory");

                let config: crate::Config = serde_json::from_value(serde_json::json!({
                    "server_name": "example.org",
                    "database_backend": "sqlite",
                    "database_path": path.to_string_lossy(),
                }))
                .expect("test config is valid");
                crate::KeyValueDatabase::load_or_create(config)
                    .await
                    .expect("test database initializes");
            })
            .await;
    }
}
