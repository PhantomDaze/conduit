//! Todo 集成通知内容构造与 Matrix 消息体生成。
//!
//! 本模块只做纯数据转换：把 todo 事件/任务快照转换为可直接发送的中文通知文本、
//! 需要提及的 Matrix 用户列表以及最终写入房间的消息 JSON。
//! 网络请求、房间状态检查与发送由集成层负责，本模块不依赖全局服务与配置。

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

use super::{
    client::{TodoEvent, TodoLink, TodoSnapshot},
    state::{format_due_at, short_id},
};

/// Matrix 用户与 todo 用户之间的绑定查找表。
///
/// 两个映射都只保存非空的绑定项；重复键以后出现的绑定为准。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkLookup {
    /// todo 用户 ID -> Matrix 用户 ID
    pub by_user_id: BTreeMap<String, String>,
    /// todo 用户名 -> Matrix 用户 ID
    pub by_username: BTreeMap<String, String>,
}

impl LinkLookup {
    /// 由绑定列表构造查找表，忽略 Matrix 用户 ID 为空的项。
    pub fn from_links(links: &[TodoLink]) -> Self {
        let mut lookup = Self::default();
        for link in links {
            let matrix_user_id = link.matrix_user_id.trim();
            if matrix_user_id.is_empty() {
                continue;
            }
            let user_id = link.user_id.trim();
            if !user_id.is_empty() {
                lookup
                    .by_user_id
                    .insert(user_id.to_string(), matrix_user_id.to_string());
            }
            let username = link.username.trim();
            if !username.is_empty() {
                lookup
                    .by_username
                    .insert(username.to_string(), matrix_user_id.to_string());
            }
        }
        lookup
    }

    /// 按 todo 用户 ID 查找 Matrix 用户 ID。
    fn matrix_for_user_id(&self, user_id: &str) -> Option<&str> {
        self.by_user_id
            .get(user_id.trim())
            .map(|matrix| matrix.trim())
            .filter(|matrix| !matrix.is_empty())
    }

    /// 按 todo 用户名查找 Matrix 用户 ID。
    fn matrix_for_username(&self, username: &str) -> Option<&str> {
        self.by_username
            .get(username.trim())
            .map(|matrix| matrix.trim())
            .filter(|matrix| !matrix.is_empty())
    }

    /// 由已解析出的 Matrix 用户 ID 反查 todo 用户 ID。
    ///
    /// 用于判断操作者是否就是接收者（避免给自己发通知）。多个 todo 用户绑定到
    /// 同一个 Matrix 用户时，按用户 ID 字典序取第一个，保证结果稳定。
    fn user_id_for_matrix(&self, matrix_user_id: &str) -> Option<&str> {
        let target = matrix_user_id.trim();
        if target.is_empty() {
            return None;
        }
        self.by_user_id.iter().find_map(|(user_id, matrix)| {
            (matrix.trim() == target).then_some(user_id.as_str())
        })
    }
}

/// 一条待发送的 Todo 通知。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notification {
    /// 通知正文（纯文本）
    pub body: String,
    /// 需要提及的 Matrix 用户 ID 列表
    pub mentions: Vec<String>,
    /// 接收者的 todo 用户 ID；多人广播（如每日摘要）时为空字符串
    pub recipient_user_id: String,
}

/// 事件类型对应的中文动作描述（包含任务标题）；`todo.created` 不通知。
fn event_action_text(kind: &str, title: &str) -> Option<String> {
    match kind {
        "todo.created" => None,
        "todo.assigned" => Some(format!("将任务「{title}」分配给你")),
        "todo.updated" => Some(format!("更新了任务「{title}」")),
        "todo.completed" => Some(format!("完成了任务「{title}」")),
        "todo.reopened" => Some(format!("重新打开了任务「{title}」")),
        "todo.archived" => Some(format!("归档了任务「{title}」")),
        "todo.unarchived" => Some(format!("取消归档了任务「{title}」")),
        "todo.deleted" => Some(format!("删除了任务「{title}」")),
        // 未知事件类型按普通更新处理，避免漏掉后续新增的事件
        _ => Some(format!("更新了任务「{title}」")),
    }
}

/// 操作者显示名：优先用户名，用户名为空白时回退到 todo 用户 ID。
fn actor_display_name(event: &TodoEvent) -> &str {
    let username = event.actor.username.trim();
    if username.is_empty() {
        event.actor.user_id.trim()
    } else {
        username
    }
}

/// 生成单条任务通知正文（actor + 动作 + 任务 ID + 可选截止时间）。
fn format_task_notification(
    actor_name: &str,
    action_text: &str,
    todo: &TodoSnapshot,
    utc_offset_minutes: i32,
) -> String {
    let mut lines = vec![
        format!("🔔 {actor_name} {action_text}"),
        format!("任务 ID：#{}", short_id(&todo.id)),
    ];
    // 截止时间能按配置时区格式化就显示，解析失败则省略
    if let Some(due) = todo
        .due_at
        .as_deref()
        .and_then(|due| format_due_at(due, utc_offset_minutes))
    {
        lines.push(format!("截止：{due}"));
    }
    lines.join("\n")
}

/// 解析 `todo.assigned` 事件的接收者（todo 用户 ID + Matrix 用户 ID）。
///
/// 规则：
/// - 目标为空或等于 owner：先尝试把 `todo.assigned` 当作字符串用户名按绑定解析；
///   仍解析不到则回退到 owner；
/// - 目标非空且不等于 owner：仅按目标 todo 用户 ID 解析绑定；解析不到返回 None，
///   绝不错误地提醒 owner。
fn resolve_assigned_recipient(
    event: &TodoEvent,
    todo: &TodoSnapshot,
    owner_user_id: &str,
    owner_matrix: &str,
    links: &LinkLookup,
) -> Option<(String, String)> {
    let target = event
        .target_user_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let target_is_owner_or_empty = match target {
        Some(value) => value == owner_user_id,
        None => true,
    };

    if target_is_owner_or_empty {
        // `assigned` 在快照中可能是布尔值或用户名字符串，只在字符串时尝试解析
        let assigned_username = todo
            .assigned
            .as_ref()
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty());
        if let Some(username) = assigned_username
            && let Some(matrix) = links.matrix_for_username(username)
        {
            let matrix = matrix.to_string();
            // 反查该 Matrix 用户对应的 todo 用户 ID；查不到时退回原始目标
            let user_id = links
                .user_id_for_matrix(&matrix)
                .map(str::to_string)
                .or_else(|| target.map(str::to_string))
                .unwrap_or_default();
            return Some((user_id, matrix));
        }
        // 未解析到其它用户：提醒 owner
        return Some((owner_user_id.to_string(), owner_matrix.to_string()));
    }

    // 目标非空且不是 owner
    let target = target?;
    let matrix = links.matrix_for_user_id(target)?;
    Some((target.to_string(), matrix.to_string()))
}

/// 根据 todo 事件构造通知；无需通知时返回 None。
///
/// 跳过规则：无任务快照、owner 未绑定 Matrix 用户、`todo.created`、操作者就是接收者、
/// assigned 目标无法解析（不误提醒 owner）。
pub fn build_event_notification(
    event: &TodoEvent,
    utc_offset_minutes: i32,
    links: &LinkLookup,
) -> Option<Notification> {
    if event.kind == "todo.created" {
        return None;
    }
    let todo = event.todo.as_ref()?;
    let owner_user_id = todo.owner_user_id.trim();
    let owner_matrix = todo.owner_matrix_user_id.trim();
    if owner_matrix.is_empty() {
        return None;
    }

    let (recipient_user_id, recipient_matrix) = if event.kind == "todo.assigned" {
        resolve_assigned_recipient(event, todo, owner_user_id, owner_matrix, links)?
    } else {
        (owner_user_id.to_string(), owner_matrix.to_string())
    };

    // 操作者即接收者时跳过，避免自己操作后给自己发通知
    if event.actor.user_id.trim() == recipient_user_id.trim() {
        return None;
    }

    let action_text = event_action_text(&event.kind, &todo.title)?;
    let body = format_task_notification(
        actor_display_name(event),
        &action_text,
        todo,
        utc_offset_minutes,
    );

    Some(Notification {
        body,
        mentions: vec![recipient_matrix],
        recipient_user_id,
    })
}

/// 生成截止时间提醒；任务已完成、owner 未绑定或截止时间无法解析时返回 None。
pub fn format_due_reminder(
    todo: &TodoSnapshot,
    utc_offset_minutes: i32,
) -> Option<Notification> {
    if todo.completed {
        return None;
    }
    let owner_matrix = todo.owner_matrix_user_id.trim();
    if owner_matrix.is_empty() {
        return None;
    }
    let due_at = todo.due_at.as_deref()?;
    let due = format_due_at(due_at, utc_offset_minutes)?;

    let body = format!(
        "⏰ 任务即将到期：「{}」\n任务 ID：#{}\n截止：{}",
        todo.title,
        short_id(&todo.id),
        due
    );

    Some(Notification {
        body,
        mentions: vec![owner_matrix.to_string()],
        recipient_user_id: todo.owner_user_id.trim().to_string(),
    })
}

/// 生成每日任务摘要；没有任何未完成且已绑定的任务时返回 None。
///
/// - 按 owner 的 Matrix 用户 ID 分组（`BTreeMap` 保证稳定顺序）；
/// - 每个用户最多显示 `max_per_user` 条，超出部分追加「…等 N 项」（N 为未显示的剩余条数）；
/// - mentions 为所有有任务用户的 Matrix 用户 ID（去重且按字典序稳定）。
pub fn build_digest(
    todos: &[TodoSnapshot],
    utc_offset_minutes: i32,
    local_date: &str,
    max_per_user: usize,
) -> Option<Notification> {
    let mut grouped: BTreeMap<&str, Vec<&TodoSnapshot>> = BTreeMap::new();
    for todo in todos {
        if todo.completed {
            continue;
        }
        let matrix = todo.owner_matrix_user_id.trim();
        if matrix.is_empty() {
            continue;
        }
        grouped.entry(matrix).or_default().push(todo);
    }
    if grouped.is_empty() {
        return None;
    }

    let mut lines = vec![format!("📅 每日任务摘要（{local_date}）")];
    let mut mentions = Vec::with_capacity(grouped.len());

    for (matrix, items) in &grouped {
        mentions.push((*matrix).to_string());

        // 同一用户的任务 owner_username 应相同；取第一条非空用户名，否则回退到 Matrix ID
        let display_name = items
            .iter()
            .find_map(|todo| {
                let username = todo.owner_username.trim();
                (!username.is_empty()).then_some(username)
            })
            .unwrap_or(matrix);

        let mut user_lines = Vec::new();
        user_lines.push(format!("{display_name}（{} 项）：", items.len()));

        for todo in items.iter().take(max_per_user) {
            let mut line = format!("- {}（#{}）", todo.title, short_id(&todo.id));
            if let Some(due) = todo
                .due_at
                .as_deref()
                .and_then(|due| format_due_at(due, utc_offset_minutes))
            {
                line.push_str(&format!(" 截止：{due}"));
            }
            user_lines.push(line);
        }

        let overflow = items.len().saturating_sub(max_per_user);
        if overflow > 0 {
            user_lines.push(format!("…等 {overflow} 项"));
        }

        lines.push(String::new());
        lines.extend(user_lines);
    }

    Some(Notification {
        body: lines.join("\n"),
        mentions,
        // 摘要是发往通知房间的多人广播，不针对单个接收者
        recipient_user_id: String::new(),
    })
}

/// 构造 Matrix `m.room.message` 消息内容。
///
/// 仅当 `mentions` 非空时附带 `m.mentions.user_ids`；不生成 `format`/`formatted_body`，
/// 通知使用 `m.text`，命令回复使用 `m.notice` 且不传 mentions。
pub fn build_message_content(msgtype: &str, body: &str, mentions: &[String]) -> Value {
    let mut content = Map::new();
    content.insert("msgtype".to_string(), Value::String(msgtype.to_string()));
    content.insert("body".to_string(), Value::String(body.to_string()));
    if !mentions.is_empty() {
        content.insert(
            "m.mentions".to_string(),
            json!({ "user_ids": mentions }),
        );
    }
    Value::Object(content)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::todo::client::{EventActor, TodoEvent, TodoLink, TodoSnapshot};

    const OFFSET: i32 = 480; // UTC+08:00

    fn sample_todo(id: &str, owner_id: &str, owner_matrix: &str) -> TodoSnapshot {
        TodoSnapshot {
            id: id.to_string(),
            group_id: "g1".to_string(),
            title: "写文档".to_string(),
            content: String::new(),
            completed: false,
            created_at: "2026-12-27T00:00:00Z".to_string(),
            updated_at: "2026-12-27T00:00:00Z".to_string(),
            archived: false,
            archived_at: None,
            folder_id: None,
            due_at: Some("2026-12-31T01:00:00Z".to_string()),
            owner_user_id: owner_id.to_string(),
            owner_username: "alice".to_string(),
            owner_matrix_user_id: owner_matrix.to_string(),
            assigned: None,
            assigned_by: None,
        }
    }

    fn sample_event(kind: &str, todo: Option<TodoSnapshot>) -> TodoEvent {
        TodoEvent {
            id: json!(1),
            kind: kind.to_string(),
            group_id: Some("g1".to_string()),
            todo_id: todo.as_ref().map(|todo| todo.id.clone()),
            actor: EventActor {
                user_id: "1".to_string(),
                username: "alice".to_string(),
            },
            target_user_id: None,
            changed_fields: Vec::new(),
            todo,
            occurred_at: Some("2026-12-27T00:00:00Z".to_string()),
        }
    }

    fn sample_links() -> LinkLookup {
        LinkLookup::from_links(&[
            TodoLink {
                matrix_user_id: "@alice:example.org".to_string(),
                user_id: "1".to_string(),
                username: "alice".to_string(),
                created_at: None,
                created_by: None,
            },
            TodoLink {
                matrix_user_id: "@bob:example.org".to_string(),
                user_id: "2".to_string(),
                username: "bob".to_string(),
                created_at: None,
                created_by: None,
            },
        ])
    }

    #[test]
    fn link_lookup_from_links_trims_and_ignores_empty_matrix_id() {
        let links = vec![
            TodoLink {
                matrix_user_id: " @alice:example.org ".to_string(),
                user_id: " 1 ".to_string(),
                username: " alice ".to_string(),
                created_at: None,
                created_by: None,
            },
            TodoLink {
                matrix_user_id: "   ".to_string(),
                user_id: "9".to_string(),
                username: "ghost".to_string(),
                created_at: None,
                created_by: None,
            },
        ];
        let lookup = LinkLookup::from_links(&links);
        assert_eq!(lookup.by_user_id.get("1").map(String::as_str), Some("@alice:example.org"));
        assert_eq!(lookup.by_username.get("alice").map(String::as_str), Some("@alice:example.org"));
        assert!(!lookup.by_user_id.contains_key("9"));
        assert!(!lookup.by_username.contains_key("ghost"));
    }

    #[test]
    fn created_event_is_skipped() {
        let event = sample_event("todo.created", Some(sample_todo("abcdef123456", "1", "@alice:example.org")));
        assert_eq!(build_event_notification(&event, OFFSET, &sample_links()), None);
    }

    #[test]
    fn missing_todo_or_unbound_owner_is_skipped() {
        let event = sample_event("todo.updated", None);
        assert_eq!(build_event_notification(&event, OFFSET, &sample_links()), None);

        let mut todo = sample_todo("abcdef123456", "1", "   ");
        todo.owner_matrix_user_id = "   ".to_string();
        let event = sample_event("todo.updated", Some(todo));
        assert_eq!(build_event_notification(&event, OFFSET, &sample_links()), None);
    }

    #[test]
    fn actor_is_owner_is_skipped() {
        let event = sample_event("todo.updated", Some(sample_todo("abcdef123456", "1", "@alice:example.org")));
        // sample_event 的 actor 就是 owner（user_id=1）
        assert_eq!(build_event_notification(&event, OFFSET, &sample_links()), None);
    }

    #[test]
    fn updated_event_notifies_owner_with_body_and_mentions() {
        let todo = sample_todo("abcdef1234567890", "1", "@alice:example.org");
        let mut event = sample_event("todo.updated", Some(todo));
        event.actor = EventActor {
            user_id: "2".to_string(),
            username: "bob".to_string(),
        };

        let notification = build_event_notification(&event, OFFSET, &sample_links()).expect("应生成通知");
        assert_eq!(notification.recipient_user_id, "1");
        assert_eq!(notification.mentions, vec!["@alice:example.org".to_string()]);
        assert!(notification.body.contains("bob"));
        assert!(notification.body.contains("更新了任务"));
        assert!(notification.body.contains("写文档"));
        assert!(notification.body.contains("#abcdef12"));
        // 2026-12-31T01:00:00Z 在 UTC+08:00 下为 2026-12-31 09:00
        assert!(notification.body.contains("截止：2026-12-31 09:00 (UTC+08:00)"));
    }

    #[test]
    fn actor_display_name_falls_back_to_user_id() {
        let todo = sample_todo("abcdef123456", "1", "@alice:example.org");
        let mut event = sample_event("todo.completed", Some(todo));
        event.actor = EventActor {
            user_id: "2".to_string(),
            username: "   ".to_string(),
        };
        let notification = build_event_notification(&event, OFFSET, &sample_links()).expect("应生成通知");
        assert!(notification.body.contains("2"));
        assert!(notification.body.contains("完成了任务"));
    }

    #[test]
    fn unknown_event_kind_falls_back_to_updated_text() {
        let todo = sample_todo("abcdef123456", "1", "@alice:example.org");
        let mut event = sample_event("todo.future_event", Some(todo));
        event.actor = EventActor {
            user_id: "2".to_string(),
            username: "bob".to_string(),
        };
        let notification = build_event_notification(&event, OFFSET, &sample_links()).expect("应生成通知");
        assert!(notification.body.contains("更新了任务"));
    }

    #[test]
    fn invalid_due_at_is_omitted() {
        let mut todo = sample_todo("abcdef123456", "1", "@alice:example.org");
        todo.due_at = Some("not-a-date".to_string());
        let mut event = sample_event("todo.reopened", Some(todo));
        event.actor = EventActor {
            user_id: "2".to_string(),
            username: "bob".to_string(),
        };
        let notification = build_event_notification(&event, OFFSET, &sample_links()).expect("应生成通知");
        assert!(!notification.body.contains("截止："));
    }

    #[test]
    fn assigned_event_resolves_target_by_user_id() {
        let todo = sample_todo("abcdef123456", "1", "@alice:example.org");
        let mut event = sample_event("todo.assigned", Some(todo));
        event.actor = EventActor {
            user_id: "1".to_string(),
            username: "alice".to_string(),
        };
        event.target_user_id = Some(" 2 ".to_string());

        let notification = build_event_notification(&event, OFFSET, &sample_links()).expect("应通知目标用户");
        assert_eq!(notification.recipient_user_id, "2");
        assert_eq!(notification.mentions, vec!["@bob:example.org".to_string()]);
        assert!(notification.body.contains("alice"));
        assert!(notification.body.contains("将任务「写文档」分配给你"));
    }

    #[test]
    fn assigned_event_with_unknown_target_does_not_notify_owner() {
        let todo = sample_todo("abcdef123456", "1", "@alice:example.org");
        let mut event = sample_event("todo.assigned", Some(todo));
        event.target_user_id = Some("999".to_string());
        assert_eq!(build_event_notification(&event, OFFSET, &sample_links()), None);
    }

    #[test]
    fn assigned_event_with_actor_equal_to_target_is_skipped() {
        let todo = sample_todo("abcdef123456", "1", "@alice:example.org");
        let mut event = sample_event("todo.assigned", Some(todo));
        event.actor = EventActor {
            user_id: "2".to_string(),
            username: "bob".to_string(),
        };
        event.target_user_id = Some("2".to_string());
        assert_eq!(build_event_notification(&event, OFFSET, &sample_links()), None);
    }

    fn assigned_todo_with_username() -> TodoSnapshot {
        let mut todo = sample_todo("abcdef123456", "1", "@alice:example.org");
        todo.assigned = Some(Value::String("bob".to_string()));
        todo
    }

    #[test]
    fn assigned_event_resolves_username_when_target_empty_or_owner() {
        let mut event = sample_event("todo.assigned", Some(assigned_todo_with_username()));
        event.actor = EventActor {
            user_id: "1".to_string(),
            username: "alice".to_string(),
        };
        event.target_user_id = None;

        let notification = build_event_notification(&event, OFFSET, &sample_links()).expect("应按用户名解析通知");
        assert_eq!(notification.recipient_user_id, "2");
        assert_eq!(notification.mentions, vec!["@bob:example.org".to_string()]);

        // 目标等于 owner 时同样尝试 assigned 用户名
        let mut event_owner_target = sample_event("todo.assigned", Some(assigned_todo_with_username()));
        event_owner_target.actor = EventActor {
            user_id: "1".to_string(),
            username: "alice".to_string(),
        };
        event_owner_target.target_user_id = Some("1".to_string());
        let notification = build_event_notification(&event_owner_target, OFFSET, &sample_links())
            .expect("应按用户名解析通知");
        assert_eq!(notification.recipient_user_id, "2");

        // 操作者就是被分配用户时跳过（self 检查使用解析出的目标 userId）
        let mut self_assign = sample_event("todo.assigned", Some(assigned_todo_with_username()));
        self_assign.actor = EventActor {
            user_id: "2".to_string(),
            username: "bob".to_string(),
        };
        assert_eq!(build_event_notification(&self_assign, OFFSET, &sample_links()), None);
    }

    #[test]
    fn assigned_event_falls_back_to_owner_when_username_unresolved() {
        // assigned 是布尔值（非字符串）时无法按用户名解析，回退 owner
        let mut todo = sample_todo("abcdef123456", "1", "@alice:example.org");
        todo.assigned = Some(Value::Bool(true));
        let mut event = sample_event("todo.assigned", Some(todo));
        event.actor = EventActor {
            user_id: "2".to_string(),
            username: "bob".to_string(),
        };
        event.target_user_id = None;

        let notification = build_event_notification(&event, OFFSET, &sample_links()).expect("应回退通知 owner");
        assert_eq!(notification.recipient_user_id, "1");
        assert_eq!(notification.mentions, vec!["@alice:example.org".to_string()]);

        // 用户名不在 links 中同样回退 owner
        let mut todo = sample_todo("abcdef123456", "1", "@alice:example.org");
        todo.assigned = Some(Value::String("nobody".to_string()));
        let mut event = sample_event("todo.assigned", Some(todo));
        event.actor = EventActor {
            user_id: "2".to_string(),
            username: "bob".to_string(),
        };
        event.target_user_id = Some("1".to_string());
        let notification = build_event_notification(&event, OFFSET, &sample_links()).expect("应回退通知 owner");
        assert_eq!(notification.recipient_user_id, "1");
        assert_eq!(notification.mentions, vec!["@alice:example.org".to_string()]);

        // 操作者就是 owner 时跳过
        event.actor = EventActor {
            user_id: "1".to_string(),
            username: "alice".to_string(),
        };
        assert_eq!(build_event_notification(&event, OFFSET, &sample_links()), None);
    }

    #[test]
    fn due_reminder_requires_incomplete_bound_and_valid_due() {
        let todo = sample_todo("abcdef123456", "1", "@alice:example.org");
        let notification = format_due_reminder(&todo, OFFSET).expect("应生成提醒");
        assert_eq!(notification.recipient_user_id, "1");
        assert_eq!(notification.mentions, vec!["@alice:example.org".to_string()]);
        assert!(notification.body.contains("写文档"));
        assert!(notification.body.contains("#abcdef12"));
        assert!(notification.body.contains("截止：2026-12-31 09:00 (UTC+08:00)"));

        let mut completed = sample_todo("abcdef123456", "1", "@alice:example.org");
        completed.completed = true;
        assert_eq!(format_due_reminder(&completed, OFFSET), None);

        let mut unbound = sample_todo("abcdef123456", "1", "@alice:example.org");
        unbound.owner_matrix_user_id = " ".to_string();
        assert_eq!(format_due_reminder(&unbound, OFFSET), None);

        let mut no_due = sample_todo("abcdef123456", "1", "@alice:example.org");
        no_due.due_at = None;
        assert_eq!(format_due_reminder(&no_due, OFFSET), None);

        let mut bad_due = sample_todo("abcdef123456", "1", "@alice:example.org");
        bad_due.due_at = Some("bad".to_string());
        assert_eq!(format_due_reminder(&bad_due, OFFSET), None);
    }

    #[test]
    fn digest_groups_filters_and_limits() {
        // 已完成的任务和未绑定用户的任务不应进入摘要
        let mut done = sample_todo("done00000000", "1", "@alice:example.org");
        done.completed = true;
        let mut unbound = sample_todo("unbound00000", "3", "");
        unbound.title = "幽灵任务".to_string();

        let mut a1 = sample_todo("aaaa11112222", "1", "@bob:example.org");
        a1.title = "任务A1".to_string();
        a1.owner_username = "bob".to_string();
        a1.due_at = None;
        let mut a2 = sample_todo("aaaa22223333", "1", "@bob:example.org");
        a2.title = "任务A2".to_string();
        a2.owner_username = "bob".to_string();
        a2.due_at = None;
        let mut a3 = sample_todo("aaaa33334444", "1", "@bob:example.org");
        a3.title = "任务A3".to_string();
        a3.owner_username = "bob".to_string();
        a3.due_at = None;

        let mut b1 = sample_todo("bbbb11112222", "2", "@alice:example.org");
        b1.title = "任务B1".to_string();
        b1.owner_username = "  ".to_string(); // 用户名为空时回退 Matrix ID

        let todos = vec![done, unbound, a1, a2, a3, b1];
        let digest = build_digest(&todos, OFFSET, "2026-12-27", 2).expect("应生成摘要");

        assert!(digest.body.starts_with("📅 每日任务摘要（2026-12-27）"));
        assert!(!digest.body.contains("已完成任务"));
        assert!(!digest.body.contains("幽灵任务"));
        // 按 Matrix ID 字典序：@alice 在前，@bob 在后
        let alice_pos = digest.body.find("@alice:example.org").expect("应回退显示 Matrix ID");
        let bob_pos = digest.body.find("bob（3 项）").expect("应显示用户名与数量");
        assert!(alice_pos < bob_pos);
        assert!(digest.body.contains("任务B1"));
        assert!(digest.body.contains("截止：2026-12-31 09:00 (UTC+08:00)"));
        assert!(digest.body.contains("任务A1"));
        assert!(digest.body.contains("任务A2"));
        assert!(!digest.body.contains("任务A3"));
        assert!(digest.body.contains("…等 1 项"));
        assert_eq!(
            digest.mentions,
            vec!["@alice:example.org".to_string(), "@bob:example.org".to_string()]
        );
        assert!(digest.recipient_user_id.is_empty());
    }

    #[test]
    fn digest_returns_none_when_no_eligible_todos() {
        assert_eq!(build_digest(&[], OFFSET, "2026-12-27", 5), None);

        let mut done = sample_todo("done00000000", "1", "@alice:example.org");
        done.completed = true;
        let unbound = sample_todo("unbound00000", "3", "");
        assert_eq!(build_digest(&[done, unbound], OFFSET, "2026-12-27", 5), None);
    }

    #[test]
    fn message_content_mentions_only_when_non_empty() {
        let content = build_message_content(
            "m.text",
            "hello",
            &["@alice:example.org".to_string()],
        );
        assert_eq!(content["msgtype"], "m.text");
        assert_eq!(content["body"], "hello");
        assert_eq!(content["m.mentions"]["user_ids"][0], "@alice:example.org");
        assert!(content.get("format").is_none());
        assert!(content.get("formatted_body").is_none());

        let notice = build_message_content("m.notice", "命令回复", &[]);
        assert_eq!(notice["msgtype"], "m.notice");
        assert_eq!(notice["body"], "命令回复");
        assert!(notice.get("m.mentions").is_none());
        assert!(notice.get("format").is_none());
    }
}
