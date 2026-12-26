use crate::Result;

use super::BotRecord;

/// 内置 bot 的持久化存储抽象。
///
/// 所有方法都只操作 bot 记录本身；虚拟 Matrix 用户的创建/删除由上层服务负责。
pub trait Data: Send + Sync {
    /// 保存（新增或覆盖）一条 bot 记录。
    fn save_bot(&self, bot: &BotRecord) -> Result<()>;
    /// 按 app_id 读取 bot 记录。
    fn get_bot(&self, app_id: &str) -> Result<Option<BotRecord>>;
    /// 删除 bot 记录，返回是否确实删除了已有记录。
    fn delete_bot(&self, app_id: &str) -> Result<bool>;
    /// 返回全部 bot 记录（顺序未定义）。
    fn all_bots(&self) -> Result<Vec<BotRecord>>;
}
