//! Todo 集成持久化状态（单一 key `state`，内容为 JSON 序列化的 `TodoState`）。

use crate::{Result, database::KeyValueDatabase, service::todo};

/// 持久化状态使用的唯一 key。
const STATE_KEY: &[u8] = b"state";

impl todo::Data for KeyValueDatabase {
    fn load_state(&self) -> Result<Option<Vec<u8>>> {
        self.id_todo_integration.get(STATE_KEY)
    }

    fn save_state(&self, bytes: &[u8]) -> Result<()> {
        self.id_todo_integration.insert(STATE_KEY, bytes)
    }
}
