use crate::{
    Error, Result,
    database::KeyValueDatabase,
    service::{self, bots::BotRecord},
};

impl service::bots::Data for KeyValueDatabase {
    fn save_bot(&self, bot: &BotRecord) -> Result<()> {
        let value = serde_json::to_vec(bot)
            .map_err(|_| Error::bad_database("Failed to serialize bot record in id_bots."))?;
        self.id_bots.insert(bot.app_id.as_bytes(), &value)
    }

    fn get_bot(&self, app_id: &str) -> Result<Option<BotRecord>> {
        self.id_bots
            .get(app_id.as_bytes())?
            .map(|bytes| {
                serde_json::from_slice(&bytes)
                    .map_err(|_| Error::bad_database("Invalid bot record in id_bots."))
            })
            .transpose()
    }

    fn delete_bot(&self, app_id: &str) -> Result<bool> {
        let existed = self.id_bots.get(app_id.as_bytes())?.is_some();
        if existed {
            self.id_bots.remove(app_id.as_bytes())?;
        }
        Ok(existed)
    }

    fn all_bots(&self) -> Result<Vec<BotRecord>> {
        self.id_bots
            .iter()
            .map(|(_, value)| {
                serde_json::from_slice(&value)
                    .map_err(|_| Error::bad_database("Invalid bot record in id_bots."))
            })
            .collect()
    }
}
