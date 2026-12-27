//! Todo 房间命令解析与执行（`!todo ...`）。
//!
//! 设计要点：
//! - 解析器 `parse_command` 为纯函数，不依赖网络或全局服务；
//! - 执行函数 `execute_command` 只依赖 `&TodoClient`，返回要发到命令房间的纯文本回复
//!   （由集成层以 `m.notice`、无 mentions 发送）；
//! - 为不依赖全局配置，命令回复中的截止时间直接显示原始 ISO8601 字符串
//!   （`截止：{due_at}`）；通知/摘要中的格式化时间由 `notify` 模块使用配置时区生成；
//! - 所有回复均不包含 api_key，并对过长输出做合理截断。

use super::{
    client::{
        CreateTodoRequest, PatchTodoRequest, TodoClient, TodoContext, TodoContextTarget,
        TodoGroup, TodoSnapshot,
    },
    state::{is_valid_due_at, short_id},
};

/// 命令回复最大字符数，超出后截断，避免向房间写入过大消息。
const MAX_REPLY_CHARS: usize = 8000;
/// 单个任务标题在回复中的最大显示字符数。
const MAX_TITLE_CHARS: usize = 200;
/// 列表命令最多显示的任务条数。
const MAX_LIST_ITEMS: usize = 50;
/// ID 前缀歧义时最多列出的候选任务数。
const MAX_AMBIGUOUS_ITEMS: usize = 5;

/// 解析后的 Todo 命令。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TodoCommand {
    /// 显示帮助
    Help,
    /// 列出可用任务组
    Groups,
    /// 列出未归档任务
    List { group: Option<String> },
    /// 分配/创建任务
    Assign {
        target: String,
        title: String,
        group: Option<String>,
        due: Option<String>,
    },
    /// 标记任务完成
    Done { id_prefix: String },
    /// 重新打开任务
    Reopen { id_prefix: String },
    /// 设置或清除截止时间
    Due { id_prefix: String, value: DueValue },
}

/// `due` 命令的截止时间取值。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DueValue {
    /// 清除截止时间（`none` / `clear`）
    Clear,
    /// 设置为指定的 RFC3339 时间
    At(String),
}

/// 用户可读的命令错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandError {
    /// 中文错误说明
    pub message: String,
}

impl std::fmt::Display for CommandError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CommandError {}

/// 构造命令错误。
fn command_error(message: impl Into<String>) -> CommandError {
    CommandError {
        message: message.into(),
    }
}

/// 命令帮助文本（纯文本）。
pub fn help_text() -> &'static str {
    "Todo 任务命令用法：
!todo help — 显示本帮助
!todo groups — 查看可用任务组
!todo list [--group <组ID>] — 查看未归档任务
!todo assign <目标> <标题...> [--group <组ID>] [--due <RFC3339>] — 分配新任务
!todo done <任务ID前缀> — 标记任务完成
!todo reopen <任务ID前缀> — 重新打开任务
!todo due <任务ID前缀> <RFC3339|none> — 设置或清除截止时间

提示：目标可以是用户名或 Matrix 用户 ID；截止时间需为带时区的 RFC3339 格式，例如 2026-12-31T09:00:00+08:00。"
}

/// 构造带用法提示的错误回复。
pub fn usage_reply(err: &CommandError) -> String {
    format!("命令错误：{}\n\n{}", err.message, help_text())
}

/// 解析 `!todo` 命令正文。
///
/// `body` 可带首尾空白；必须以 `!todo` 开头且后接空白或结尾（`!todohelp` 视为错误）。
/// 无子命令时返回 [`TodoCommand::Help`]。
pub fn parse_command(body: &str) -> Result<TodoCommand, CommandError> {
    let trimmed = body.trim();
    let rest = trimmed.strip_prefix("!todo").ok_or_else(|| {
        command_error("命令必须以 !todo 开头，发送 !todo help 查看用法。")
    })?;
    if let Some(next) = rest.chars().next()
        && !next.is_whitespace()
    {
        return Err(command_error(
            "!todo 后需用空格分隔子命令，发送 !todo help 查看用法。",
        ));
    }

    let rest = rest.trim();
    if rest.is_empty() {
        return Ok(TodoCommand::Help);
    }

    let args = shell_words::split(rest)
        .map_err(|_| command_error("参数解析失败，请检查引号是否成对闭合。"))?;
    let Some((subcommand, tail)) = args.split_first() else {
        return Ok(TodoCommand::Help);
    };

    match subcommand.as_str() {
        "help" => {
            if !tail.is_empty() {
                return Err(command_error("help 命令不接受参数。"));
            }
            Ok(TodoCommand::Help)
        }
        "groups" => {
            if !tail.is_empty() {
                return Err(command_error("groups 命令不接受参数。"));
            }
            Ok(TodoCommand::Groups)
        }
        "list" => parse_list(tail),
        "assign" => parse_assign(tail),
        "done" => parse_single_id(tail, "done").map(|id_prefix| TodoCommand::Done { id_prefix }),
        "reopen" => {
            parse_single_id(tail, "reopen").map(|id_prefix| TodoCommand::Reopen { id_prefix })
        }
        "due" => parse_due(tail),
        other => Err(command_error(format!(
            "未知子命令：{other}。发送 !todo help 查看用法。"
        ))),
    }
}

/// 写入单个选项值并校验非空、不重复。
fn set_option_value(
    slot: &mut Option<String>,
    name: &str,
    raw: &str,
) -> Result<(), CommandError> {
    if slot.is_some() {
        return Err(command_error(format!("重复指定了 {name} 参数。")));
    }
    let value = raw.trim();
    if value.is_empty() {
        return Err(command_error(format!("{name} 的值不能为空。")));
    }
    *slot = Some(value.to_string());
    Ok(())
}

/// 校验并写入 `--due` 选项值（必须是带时区的 RFC3339 时间）。
fn set_due_option(slot: &mut Option<String>, raw: &str) -> Result<(), CommandError> {
    if slot.is_some() {
        return Err(command_error("重复指定了 --due 参数。"));
    }
    let value = validate_due_at(raw, "--due")?;
    *slot = Some(value);
    Ok(())
}

/// 校验截止时间字符串是否为带时区的 RFC3339，返回去空白后的值。
fn validate_due_at(raw: &str, name: &str) -> Result<String, CommandError> {
    let value = raw.trim();
    if value.is_empty() {
        return Err(command_error(format!("{name} 的值不能为空。")));
    }
    if !is_valid_due_at(value) {
        return Err(command_error(format!(
            "无效的截止时间「{value}」：{name} 需要带时区的 RFC3339 时间，例如 2026-12-31T09:00:00+08:00。"
        )));
    }
    Ok(value.to_string())
}

/// 解析 `list [--group <id>]`。
fn parse_list(args: &[String]) -> Result<TodoCommand, CommandError> {
    let mut group: Option<String> = None;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg == "--group" {
            let value = args
                .get(index + 1)
                .ok_or_else(|| command_error("--group 缺少任务组 ID。"))?;
            set_option_value(&mut group, "--group", value)?;
            index += 2;
        } else if let Some(value) = arg.strip_prefix("--group=") {
            set_option_value(&mut group, "--group", value)?;
            index += 1;
        } else {
            return Err(command_error(format!(
                "list 不支持参数：{arg}（仅支持 --group <组ID>）。"
            )));
        }
    }
    Ok(TodoCommand::List { group })
}

/// 解析 `assign <target> <title...> [--group <id>] [--due <ISO8601>]`。
///
/// 选项可以出现在标题前后；target 是第一个非选项参数，title 是其余非选项参数
/// 去空白后用单空格拼接的结果。
fn parse_assign(args: &[String]) -> Result<TodoCommand, CommandError> {
    let mut group: Option<String> = None;
    let mut due: Option<String> = None;
    let mut positionals: Vec<String> = Vec::new();
    let mut index = 0;

    while index < args.len() {
        let arg = &args[index];
        if arg == "--group" {
            let value = args
                .get(index + 1)
                .ok_or_else(|| command_error("--group 缺少任务组 ID。"))?;
            set_option_value(&mut group, "--group", value)?;
            index += 2;
        } else if let Some(value) = arg.strip_prefix("--group=") {
            set_option_value(&mut group, "--group", value)?;
            index += 1;
        } else if arg == "--due" {
            let value = args
                .get(index + 1)
                .ok_or_else(|| command_error("--due 缺少截止时间。"))?;
            set_due_option(&mut due, value)?;
            index += 2;
        } else if let Some(value) = arg.strip_prefix("--due=") {
            set_due_option(&mut due, value)?;
            index += 1;
        } else if arg.starts_with("--") {
            return Err(command_error(format!(
                "未知选项：{arg}（assign 仅支持 --group 与 --due）。"
            )));
        } else {
            positionals.push(arg.clone());
            index += 1;
        }
    }

    let mut positionals = positionals.into_iter();
    let target = positionals
        .next()
        .ok_or_else(|| command_error("assign 缺少目标用户。"))?;
    let target = target.trim();
    if target.is_empty() {
        return Err(command_error("assign 的目标用户不能为空。"));
    }

    let title = positionals
        .map(|part| part.trim().to_string())
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if title.is_empty() {
        return Err(command_error("assign 缺少任务标题。"));
    }

    Ok(TodoCommand::Assign {
        target: target.to_string(),
        title,
        group,
        due,
    })
}

/// 解析需要恰好一个非空任务 ID 前缀参数的命令（done / reopen）。
fn parse_single_id(args: &[String], subcommand: &str) -> Result<String, CommandError> {
    if args.len() != 1 {
        return Err(command_error(format!(
            "{subcommand} 命令需要恰好 1 个任务 ID 前缀参数。"
        )));
    }
    let id_prefix = args[0].trim();
    if id_prefix.is_empty() {
        return Err(command_error(format!(
            "{subcommand} 的任务 ID 前缀不能为空。"
        )));
    }
    Ok(id_prefix.to_string())
}

/// 解析 `due <id_prefix> <RFC3339|none|clear>`。
fn parse_due(args: &[String]) -> Result<TodoCommand, CommandError> {
    if args.len() != 2 {
        return Err(command_error(
            "due 命令需要恰好 2 个参数：<任务ID前缀> <RFC3339时间|none>。",
        ));
    }
    let id_prefix = args[0].trim();
    if id_prefix.is_empty() {
        return Err(command_error("due 的任务 ID 前缀不能为空。"));
    }
    let raw_value = args[1].trim();
    if raw_value.is_empty() {
        return Err(command_error(
            "due 的截止时间不能为空；如需清除请填写 none 或 clear。",
        ));
    }
    let value = if raw_value.eq_ignore_ascii_case("none")
        || raw_value.eq_ignore_ascii_case("clear")
    {
        DueValue::Clear
    } else {
        DueValue::At(validate_due_at(raw_value, "due")?)
    };
    Ok(TodoCommand::Due {
        id_prefix: id_prefix.to_string(),
        value,
    })
}

/// 按字符数截断文本，超出时以省略号结尾，避免回复过长。
fn truncate_text(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut truncated: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    truncated.push('…');
    truncated
}

/// 根据参数与上下文中的可用组选择任务组。
///
/// 优先级：显式 `--group` > 唯一组 > id 为 `default` 的组 > 多组报错。
/// 没有任何可用组时始终报错。
pub fn resolve_group_choice(
    groups: &[TodoGroup],
    requested: Option<&str>,
) -> Result<String, String> {
    if groups.is_empty() {
        return Err("当前没有可用的任务组，请联系管理员将你加入任务组。".to_string());
    }

    let available = || {
        groups
            .iter()
            .map(|group| format!("{}（{}）", group.id, group.name))
            .collect::<Vec<_>>()
            .join("、")
    };

    if let Some(requested) = requested.map(str::trim).filter(|group| !group.is_empty()) {
        if groups.iter().any(|group| group.id == requested) {
            return Ok(requested.to_string());
        }
        return Err(format!(
            "找不到任务组「{requested}」。可用组：{}",
            available()
        ));
    }

    if groups.len() == 1 {
        return Ok(groups[0].id.clone());
    }
    if let Some(default_group) = groups.iter().find(|group| group.id == "default") {
        return Ok(default_group.id.clone());
    }
    Err(format!(
        "存在多个任务组，请使用 --group 指定。可用组：{}",
        available()
    ))
}

/// 在上下文中解析 assign 的目标，返回 todo 用户名（用于传给 assignedTo）。
///
/// 只在指定任务组 `group_id` 的目标中匹配：用户名 / Matrix 用户 ID / todo 用户 ID；
/// 其次允许匹配自己（Matrix 用户 ID / 用户名 / todo 用户 ID）并回退为自己的用户名。
pub fn resolve_target(
    context: &TodoContext,
    group_id: &str,
    sender_matrix_user_id: &str,
    target: &str,
) -> Option<String> {
    let target = target.trim();
    if target.is_empty() {
        return None;
    }

    if let Some(found) = context.targets.iter().find(|item| {
        item.group_id == group_id
            && (item.username == target
                || item.matrix_user_id == target
                || item.user_id == target)
    }) {
        return Some(found.username.clone());
    }

    if let Some(user) = context.user.as_ref()
        && (sender_matrix_user_id.trim() == target
            || user.username == target
            || user.user_id == target)
    {
        return Some(user.username.clone());
    }

    None
}

/// 格式化指定任务组内可用目标列表，用于「找不到目标」的错误回复。
///
/// 仅列出所选任务组的成员，并补充发送者自己（去重）。
fn format_available_targets(
    context: &TodoContext,
    group_id: &str,
    sender_matrix_user_id: &str,
) -> String {
    let mut entries: Vec<String> = Vec::new();
    let mut seen_matrix: Vec<String> = Vec::new();
    let group_targets: Vec<&TodoContextTarget> = context
        .targets
        .iter()
        .filter(|target| target.group_id == group_id)
        .collect();

    for target in &group_targets {
        let matrix = target.matrix_user_id.trim();
        let username = target.username.trim();
        let entry = if matrix.is_empty() {
            username.to_string()
        } else {
            format!("{username}（{matrix}）")
        };
        if !entry.is_empty() && !entries.contains(&entry) {
            entries.push(entry);
        }
        if !matrix.is_empty() && !seen_matrix.iter().any(|item| item == matrix) {
            seen_matrix.push(matrix.to_string());
        }
    }

    // 自己同样可以按 Matrix 用户 ID 作为目标，若所选组列表中没有则补上
    if let Some(user) = context.user.as_ref() {
        let sender = sender_matrix_user_id.trim();
        let username = user.username.trim();
        if !username.is_empty() {
            let already_listed = (!sender.is_empty() && seen_matrix.iter().any(|m| m == sender))
                || group_targets
                    .iter()
                    .any(|item| item.username.trim() == username);
            if !already_listed {
                entries.push(if sender.is_empty() {
                    username.to_string()
                } else {
                    format!("{username}（{sender}）")
                });
            }
        }
    }

    if entries.is_empty() {
        "（无）".to_string()
    } else {
        entries.join("、")
    }
}

/// 按 ID 前缀唯一匹配任务。
///
/// 匹配规则为 `todo.id.starts_with(prefix)`，完整 ID 也自然匹配。
/// 无匹配或匹配到多个任务时返回带中文说明的 [`CommandError`]（多个时列出前几个候选）。
pub fn match_todo_by_prefix<'a>(
    todos: &'a [TodoSnapshot],
    prefix: &str,
) -> Result<&'a TodoSnapshot, CommandError> {
    let prefix = prefix.trim();
    if prefix.is_empty() {
        return Err(command_error("任务 ID 前缀不能为空。"));
    }

    let matches: Vec<&TodoSnapshot> = todos
        .iter()
        .filter(|todo| todo.id.starts_with(prefix))
        .collect();

    match matches.as_slice() {
        [] => Err(command_error(format!(
            "未找到 ID 以「{prefix}」开头的任务。"
        ))),
        [single] => Ok(*single),
        many => {
            let mut lines = many
                .iter()
                .take(MAX_AMBIGUOUS_ITEMS)
                .map(|todo| format!("#{} {}", short_id(&todo.id), todo.title))
                .collect::<Vec<_>>();
            if many.len() > MAX_AMBIGUOUS_ITEMS {
                lines.push(format!("…另有 {} 个匹配", many.len() - MAX_AMBIGUOUS_ITEMS));
            }
            Err(command_error(format!(
                "ID 前缀「{prefix}」匹配到多个任务，请提供更长的前缀：\n{}",
                lines.join("\n")
            )))
        }
    }
}

/// 执行命令并返回发到命令房间的纯文本回复。
///
/// 所有命令都会先调用 `client.context` 校验绑定状态；未绑定或接口出错时返回对应提示。
pub async fn execute_command(
    client: &TodoClient,
    sender_matrix_user_id: &str,
    command: &TodoCommand,
) -> String {
    let sender = sender_matrix_user_id.trim();
    let context = match client.context(sender).await {
        Ok(context) => context,
        Err(error) => return error.user_message(),
    };

    if !context.linked || context.user.is_none() {
        return "当前 Matrix 账号尚未绑定 Todo 账号，请联系管理员绑定后再使用 !todo 命令。"
            .to_string();
    }

    let reply = match command {
        TodoCommand::Help => help_text().to_string(),
        TodoCommand::Groups => format_groups(&context),
        TodoCommand::List { group } => match client.list_todos(sender, group.as_deref()).await {
            Ok(todos) => format_todo_list(&todos, group.as_deref()),
            Err(error) => error.user_message(),
        },
        TodoCommand::Assign {
            target,
            title,
            group,
            due,
        } => {
            execute_assign(
                client,
                sender,
                &context,
                target,
                title,
                group.as_deref(),
                due.as_deref(),
            )
            .await
        }
        TodoCommand::Done { id_prefix } => {
            execute_status_update(client, sender, id_prefix, true).await
        }
        TodoCommand::Reopen { id_prefix } => {
            execute_status_update(client, sender, id_prefix, false).await
        }
        TodoCommand::Due { id_prefix, value } => {
            execute_due_update(client, sender, id_prefix, value).await
        }
    };

    truncate_text(&reply, MAX_REPLY_CHARS)
}

/// 格式化 `groups` 命令回复。
fn format_groups(context: &TodoContext) -> String {
    if context.groups.is_empty() {
        return "当前没有可用的任务组。".to_string();
    }
    let mut lines = vec!["可用任务组：".to_string()];
    for group in &context.groups {
        lines.push(format!("{}: {}（{}）", group.id, group.name, group.role));
    }
    lines.join("\n")
}

/// 格式化 `list` 命令回复：过滤归档任务，截止时间显示原始 ISO 字符串。
fn format_todo_list(todos: &[TodoSnapshot], group: Option<&str>) -> String {
    let active: Vec<&TodoSnapshot> = todos.iter().filter(|todo| !todo.archived).collect();
    if active.is_empty() {
        return match group {
            Some(group) => format!("任务组「{group}」下没有未归档的任务。"),
            None => "当前没有未归档的任务。".to_string(),
        };
    }

    let mut lines = Vec::new();
    match group {
        Some(group) => lines.push(format!("任务列表（组：{group}）：")),
        None => lines.push("任务列表：".to_string()),
    }

    for todo in active.iter().take(MAX_LIST_ITEMS) {
        let status = if todo.completed { "已完成" } else { "未完成" };
        let mut line = format!(
            "#{} [{status}] {}",
            short_id(&todo.id),
            truncate_text(&todo.title, MAX_TITLE_CHARS)
        );
        if let Some(due) = todo
            .due_at
            .as_deref()
            .map(str::trim)
            .filter(|due| !due.is_empty())
        {
            line.push_str(&format!(" 截止：{due}"));
        }
        lines.push(line);
    }

    if active.len() > MAX_LIST_ITEMS {
        lines.push(format!(
            "…另有 {} 项未显示",
            active.len() - MAX_LIST_ITEMS
        ));
    }
    lines.join("\n")
}

/// 执行 `assign`：先解析任务组，再在该组内解析目标并创建任务、回复结果。
///
/// 组解析失败（未知组、多组未指定等）会优先报错；目标解析失败时仅列出所选组的可用目标。
async fn execute_assign(
    client: &TodoClient,
    sender: &str,
    context: &TodoContext,
    target: &str,
    title: &str,
    group: Option<&str>,
    due: Option<&str>,
) -> String {
    let group_id = match resolve_group_choice(&context.groups, group) {
        Ok(group_id) => group_id,
        Err(message) => return message,
    };

    let Some(target_username) = resolve_target(context, &group_id, sender, target) else {
        return format!(
            "未找到目标用户「{}」。可用目标：{}",
            target.trim(),
            format_available_targets(context, &group_id, sender)
        );
    };

    let request = CreateTodoRequest {
        matrix_user_id: sender.to_string(),
        group_id: group_id.clone(),
        title: title.trim().to_string(),
        assigned_to: Some(target_username.clone()),
        due_at: due.map(|due| due.trim().to_string()),
        ..Default::default()
    };

    let todo = match client.create_todo(&request).await {
        Ok(todo) => todo,
        Err(error) => return error.user_message(),
    };

    let mut lines = vec![format!(
        "已创建任务「{}」#{}",
        truncate_text(&todo.title, MAX_TITLE_CHARS),
        short_id(&todo.id)
    )];
    lines.push(format!("分配给：{target_username}"));
    lines.push(format!("任务组：{group_id}"));

    // 优先显示服务端返回的 dueAt；缺失时回退到请求中传入的截止时间
    let due_display = todo
        .due_at
        .as_deref()
        .map(str::trim)
        .filter(|due| !due.is_empty())
        .map(str::to_string)
        .or_else(|| due.map(str::trim).filter(|due| !due.is_empty()).map(str::to_string));
    if let Some(due_display) = due_display {
        lines.push(format!("截止：{due_display}"));
    }

    lines.join("\n")
}

/// 执行 `done` / `reopen`：先拉取全部任务按前缀定位，再 PATCH completed。
async fn execute_status_update(
    client: &TodoClient,
    sender: &str,
    id_prefix: &str,
    completed: bool,
) -> String {
    let todos = match client.list_todos(sender, None).await {
        Ok(todos) => todos,
        Err(error) => return error.user_message(),
    };
    let todo = match match_todo_by_prefix(&todos, id_prefix) {
        Ok(todo) => todo,
        Err(error) => return error.message,
    };
    let todo_id = todo.id.clone();

    let patch = PatchTodoRequest {
        matrix_user_id: sender.to_string(),
        completed: Some(completed),
        ..Default::default()
    };
    let updated = match client.patch_todo(&todo_id, &patch).await {
        Ok(updated) => updated,
        Err(error) => return error.user_message(),
    };

    let title = truncate_text(&updated.title, MAX_TITLE_CHARS);
    let short = short_id(&updated.id);
    if completed {
        format!("已标记任务「{title}」#{short} 为已完成。")
    } else {
        format!("已重新打开任务「{title}」#{short}。")
    }
}

/// 执行 `due`：先拉取全部任务按前缀定位，再 PATCH dueAt。
async fn execute_due_update(
    client: &TodoClient,
    sender: &str,
    id_prefix: &str,
    value: &DueValue,
) -> String {
    let todos = match client.list_todos(sender, None).await {
        Ok(todos) => todos,
        Err(error) => return error.user_message(),
    };
    let todo = match match_todo_by_prefix(&todos, id_prefix) {
        Ok(todo) => todo,
        Err(error) => return error.message,
    };
    let todo_id = todo.id.clone();

    let due_patch = match value {
        DueValue::Clear => Some(None),
        DueValue::At(due) => Some(Some(due.clone())),
    };
    let patch = PatchTodoRequest {
        matrix_user_id: sender.to_string(),
        due_at: due_patch,
        ..Default::default()
    };
    let updated = match client.patch_todo(&todo_id, &patch).await {
        Ok(updated) => updated,
        Err(error) => return error.user_message(),
    };

    let title = truncate_text(&updated.title, MAX_TITLE_CHARS);
    let short = short_id(&updated.id);
    match value {
        DueValue::Clear => format!("已清除任务「{title}」#{short} 的截止时间。"),
        DueValue::At(due) => format!("已设置任务「{title}」#{short} 的截止时间为 {due}。"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::todo::client::{ContextUser, TodoSnapshot};

    fn sample_todo(id: &str, title: &str) -> TodoSnapshot {
        TodoSnapshot {
            id: id.to_string(),
            group_id: "g1".to_string(),
            title: title.to_string(),
            content: String::new(),
            completed: false,
            created_at: "2026-12-27T00:00:00Z".to_string(),
            updated_at: "2026-12-27T00:00:00Z".to_string(),
            archived: false,
            archived_at: None,
            folder_id: None,
            due_at: Some("2026-12-31T09:00:00+08:00".to_string()),
            owner_user_id: "1".to_string(),
            owner_username: "alice".to_string(),
            owner_matrix_user_id: "@alice:example.org".to_string(),
            assigned: None,
            assigned_by: None,
        }
    }

    fn context_with_groups(groups: Vec<TodoGroup>) -> TodoContext {
        TodoContext {
            linked: true,
            user: Some(ContextUser {
                user_id: "1".to_string(),
                username: "alice".to_string(),
            }),
            groups,
            targets: Vec::new(),
        }
    }

    fn group(id: &str, name: &str) -> TodoGroup {
        TodoGroup {
            id: id.to_string(),
            name: name.to_string(),
            role: "member".to_string(),
        }
    }

    #[test]
    fn parse_requires_todo_prefix() {
        assert!(parse_command("").is_err());
        assert!(parse_command("help").is_err());
        assert!(parse_command("!todohelp").is_err());
        assert!(parse_command("!todolist").is_err());
        // 前缀后是空白则合法
        assert_eq!(parse_command("!todo\tlist").unwrap(), TodoCommand::List { group: None });
    }

    #[test]
    fn parse_empty_body_or_help_returns_help() {
        assert_eq!(parse_command("!todo").unwrap(), TodoCommand::Help);
        assert_eq!(parse_command("  !todo   ").unwrap(), TodoCommand::Help);
        assert_eq!(parse_command("!todo help").unwrap(), TodoCommand::Help);
        assert!(parse_command("!todo help extra").is_err());
    }

    #[test]
    fn parse_groups_and_list() {
        assert_eq!(parse_command("!todo groups").unwrap(), TodoCommand::Groups);
        assert!(parse_command("!todo groups extra").is_err());

        assert_eq!(
            parse_command("!todo list").unwrap(),
            TodoCommand::List { group: None }
        );
        assert_eq!(
            parse_command("!todo list --group g1").unwrap(),
            TodoCommand::List {
                group: Some("g1".to_string())
            }
        );
        assert_eq!(
            parse_command("!todo list --group=g2").unwrap(),
            TodoCommand::List {
                group: Some("g2".to_string())
            }
        );
        assert!(parse_command("!todo list extra").is_err());
        assert!(parse_command("!todo list --group").is_err());
        assert!(parse_command("!todo list --group=").is_err());
        assert!(parse_command("!todo list --group g1 --group g2").is_err());
        assert!(parse_command("!todo list --other x").is_err());
    }

    #[test]
    fn parse_assign_basic_and_title_joining() {
        assert_eq!(
            parse_command("!todo assign alice 写 文档").unwrap(),
            TodoCommand::Assign {
                target: "alice".to_string(),
                title: "写 文档".to_string(),
                group: None,
                due: None,
            }
        );
        // 引号保留内部空格，多个参数用单空格拼接
        assert_eq!(
            parse_command("!todo assign \"bob\" \"写 好\" 文档").unwrap(),
            TodoCommand::Assign {
                target: "bob".to_string(),
                title: "写 好 文档".to_string(),
                group: None,
                due: None,
            }
        );
    }

    #[test]
    fn parse_assign_options_before_and_after_title() {
        assert_eq!(
            parse_command("!todo assign --group=g1 --due 2026-12-31T09:00:00+08:00 bob Fix bug")
                .unwrap(),
            TodoCommand::Assign {
                target: "bob".to_string(),
                title: "Fix bug".to_string(),
                group: Some("g1".to_string()),
                due: Some("2026-12-31T09:00:00+08:00".to_string()),
            }
        );
        // 选项穿插在标题参数之间
        assert_eq!(
            parse_command("!todo assign bob Fix --group g1 bug --due=2026-12-31T01:00:00Z")
                .unwrap(),
            TodoCommand::Assign {
                target: "bob".to_string(),
                title: "Fix bug".to_string(),
                group: Some("g1".to_string()),
                due: Some("2026-12-31T01:00:00Z".to_string()),
            }
        );
    }

    #[test]
    fn parse_assign_errors() {
        // 缺少目标 / 标题
        assert!(parse_command("!todo assign").is_err());
        assert!(parse_command("!todo assign bob").is_err());
        assert!(parse_command("!todo assign bob \"\"").is_err());
        assert!(parse_command("!todo assign \"  \" title").is_err());
        // 未知选项
        assert!(parse_command("!todo assign bob title --priority high").is_err());
        // 选项缺少值
        assert!(parse_command("!todo assign bob title --group").is_err());
        assert!(parse_command("!todo assign bob title --due").is_err());
        // 重复选项
        assert!(parse_command("!todo assign bob title --group g1 --group g2").is_err());
        assert!(
            parse_command("!todo assign bob title --due 2026-12-31T09:00:00Z --due 2026-12-31T09:00:00Z")
                .is_err()
        );
        // 截止时间非法（无时区或格式错误）
        let err = parse_command("!todo assign bob title --due 2026-12-31 09:00").unwrap_err();
        assert!(err.message.contains("截止时间"));
        assert!(parse_command("!todo assign bob title --due=2026-12-31T09:00:00").is_err());
        assert!(parse_command("!todo assign bob title --due=").is_err());
    }

    #[test]
    fn parse_done_and_reopen() {
        assert_eq!(
            parse_command("!todo done abc123").unwrap(),
            TodoCommand::Done {
                id_prefix: "abc123".to_string()
            }
        );
        assert_eq!(
            parse_command("!todo done  abc123 ").unwrap(),
            TodoCommand::Done {
                id_prefix: "abc123".to_string()
            }
        );
        assert_eq!(
            parse_command("!todo reopen def456").unwrap(),
            TodoCommand::Reopen {
                id_prefix: "def456".to_string()
            }
        );
        assert!(parse_command("!todo done").is_err());
        assert!(parse_command("!todo done a b").is_err());
        assert!(parse_command("!todo done \"\"").is_err());
        assert!(parse_command("!todo reopen").is_err());
        assert!(parse_command("!todo reopen a b").is_err());
        assert!(parse_command("!todo reopen \"  \"").is_err());
    }

    #[test]
    fn parse_due_clear_and_at() {
        for clear_word in ["none", "NONE", "Clear", "cLeAr"] {
            assert_eq!(
                parse_command(&format!("!todo due abc {clear_word}")).unwrap(),
                TodoCommand::Due {
                    id_prefix: "abc".to_string(),
                    value: DueValue::Clear,
                }
            );
        }
        assert_eq!(
            parse_command("!todo due abc 2026-12-31T09:00:00+08:00").unwrap(),
            TodoCommand::Due {
                id_prefix: "abc".to_string(),
                value: DueValue::At("2026-12-31T09:00:00+08:00".to_string()),
            }
        );
        // 参数数量错误
        assert!(parse_command("!todo due abc").is_err());
        assert!(parse_command("!todo due a b c").is_err());
        assert!(parse_command("!todo due \"\" none").is_err());
        assert!(parse_command("!todo due abc \"\"").is_err());
        // 非法时间
        assert!(parse_command("!todo due abc 2026-12-31").is_err());
        assert!(parse_command("!todo due abc tomorrow").is_err());
    }

    #[test]
    fn parse_unknown_subcommand_and_bad_quotes() {
        let err = parse_command("!todo nope").unwrap_err();
        assert!(err.message.contains("未知子命令"));
        assert!(parse_command("!todo assign bob \"unclosed").is_err());
    }

    #[test]
    fn help_and_usage_reply_include_commands_and_error() {
        let help = help_text();
        for keyword in ["help", "groups", "list", "assign", "done", "reopen", "due"] {
            assert!(help.contains(keyword), "帮助文本缺少 {keyword}");
        }
        let err = CommandError {
            message: "缺少目标".to_string(),
        };
        let reply = usage_reply(&err);
        assert!(reply.contains("缺少目标"));
        assert!(reply.contains("用法"));
        assert!(reply.contains("!todo assign"));
    }

    #[test]
    fn resolve_group_choice_precedence() {
        let groups = vec![group("g1", "一组"), group("default", "默认组")];
        // --group 优先
        assert_eq!(
            resolve_group_choice(&groups, Some("g1")).unwrap(),
            "g1".to_string()
        );
        // 多组时优先 default
        assert_eq!(
            resolve_group_choice(&groups, None).unwrap(),
            "default".to_string()
        );
        // 不存在的组报错并列出可用组
        let err = resolve_group_choice(&groups, Some("missing")).unwrap_err();
        assert!(err.contains("找不到任务组"));
        assert!(err.contains("g1（一组）"));
        assert!(err.contains("default（默认组）"));

        // 唯一组自动选中
        let single = vec![group("only", "唯一组")];
        assert_eq!(
            resolve_group_choice(&single, None).unwrap(),
            "only".to_string()
        );
        // 多组且没有 default 时报错
        let multi = vec![group("g1", "一组"), group("g2", "二组")];
        let err = resolve_group_choice(&multi, None).unwrap_err();
        assert!(err.contains("多个任务组"));
        assert!(err.contains("g1（一组）"));
        assert!(err.contains("g2（二组）"));
        // 无可用组
        assert!(resolve_group_choice(&[], None).unwrap_err().contains("没有可用的任务组"));
        assert!(resolve_group_choice(&[], Some("g1")).unwrap_err().contains("没有可用的任务组"));
    }

    #[test]
    fn resolve_target_matches_targets_and_self() {
        let mut context = context_with_groups(vec![group("g1", "一组")]);
        context.targets = vec![
            TodoContextTarget {
                group_id: "g1".to_string(),
                user_id: "2".to_string(),
                username: "bob".to_string(),
                matrix_user_id: "@bob:example.org".to_string(),
            },
            TodoContextTarget {
                group_id: "g1".to_string(),
                user_id: "3".to_string(),
                username: "carol".to_string(),
                matrix_user_id: "@carol:example.org".to_string(),
            },
        ];

        assert_eq!(
            resolve_target(&context, "g1", "@alice:example.org", "bob"),
            Some("bob".to_string())
        );
        assert_eq!(
            resolve_target(&context, "g1", "@alice:example.org", "@carol:example.org"),
            Some("carol".to_string())
        );
        assert_eq!(
            resolve_target(&context, "g1", "@alice:example.org", "3"),
            Some("carol".to_string())
        );
        // 自己的 Matrix ID / 用户名映射到自己
        assert_eq!(
            resolve_target(&context, "g1", "@alice:example.org", "@alice:example.org"),
            Some("alice".to_string())
        );
        assert_eq!(
            resolve_target(&context, "g1", "@alice:example.org", "alice"),
            Some("alice".to_string())
        );
        assert_eq!(
            resolve_target(&context, "g1", "@alice:example.org", "nobody"),
            None
        );
        assert_eq!(resolve_target(&context, "g1", "@alice:example.org", "   "), None);
    }

    #[test]
    fn resolve_target_scopes_matches_to_selected_group() {
        // 不同组内存在相同 user_id / 用户名，匹配必须限定在所选任务组
        let mut context = context_with_groups(vec![group("g1", "一组"), group("g2", "二组")]);
        context.targets = vec![
            TodoContextTarget {
                group_id: "g1".to_string(),
                user_id: "2".to_string(),
                username: "bob".to_string(),
                matrix_user_id: "@bob:g1.example.org".to_string(),
            },
            TodoContextTarget {
                group_id: "g2".to_string(),
                user_id: "2".to_string(),
                username: "robert".to_string(),
                matrix_user_id: "@robert:g2.example.org".to_string(),
            },
            TodoContextTarget {
                group_id: "g2".to_string(),
                user_id: "3".to_string(),
                username: "bob".to_string(),
                matrix_user_id: "@bob:g2.example.org".to_string(),
            },
        ];

        // 相同 user_id 在不同组分别解析为各自组的用户
        assert_eq!(
            resolve_target(&context, "g1", "@alice:example.org", "2"),
            Some("bob".to_string())
        );
        assert_eq!(
            resolve_target(&context, "g2", "@alice:example.org", "2"),
            Some("robert".to_string())
        );
        // 相同用户名在不同组分别解析为各自组的用户
        assert_eq!(
            resolve_target(&context, "g2", "@alice:example.org", "bob"),
            Some("bob".to_string())
        );
        // 跨组目标必须被拒绝
        assert_eq!(
            resolve_target(&context, "g1", "@alice:example.org", "robert"),
            None
        );
        assert_eq!(
            resolve_target(&context, "g1", "@alice:example.org", "@bob:g2.example.org"),
            None
        );
        assert_eq!(
            resolve_target(&context, "g2", "@alice:example.org", "@bob:g1.example.org"),
            None
        );
        // 仅存在于其他组的 user_id 不能跨组匹配
        assert_eq!(resolve_target(&context, "g1", "@alice:example.org", "3"), None);
    }

    #[test]
    fn resolve_target_matches_self_by_user_id() {
        let mut context = context_with_groups(vec![group("g1", "一组"), group("g2", "二组")]);
        context.targets = vec![
            TodoContextTarget {
                group_id: "g1".to_string(),
                user_id: "2".to_string(),
                username: "bob".to_string(),
                matrix_user_id: "@bob:example.org".to_string(),
            },
            // 其他组里 user_id 相同的用户不应干扰自己匹配
            TodoContextTarget {
                group_id: "g2".to_string(),
                user_id: "1".to_string(),
                username: "alice-clone".to_string(),
                matrix_user_id: "@clone:example.org".to_string(),
            },
        ];

        // 自己可以通过 todo 用户 ID 匹配
        assert_eq!(
            resolve_target(&context, "g1", "@alice:example.org", "1"),
            Some("alice".to_string())
        );
    }

    #[test]
    fn match_todo_by_prefix_unique_full_and_missing() {
        let todos = vec![
            sample_todo("abcdef123456", "任务一"),
            sample_todo("abc999888777", "任务二"),
            sample_todo("zzz000000000", "任务三"),
        ];
        assert_eq!(
            match_todo_by_prefix(&todos, "zzz").unwrap().id,
            "zzz000000000"
        );
        // 完整 ID 也匹配
        assert_eq!(
            match_todo_by_prefix(&todos, "abcdef123456").unwrap().id,
            "abcdef123456"
        );
        // 歧义前缀
        let err = match match_todo_by_prefix(&todos, "abc") {
            Err(err) => err,
            Ok(_) => panic!("歧义前缀应报错"),
        };
        assert!(err.message.contains("匹配到多个任务"));
        assert!(err.message.contains("#abcdef12"));
        assert!(err.message.contains("#abc99988"));
        // 无匹配
        let err = match match_todo_by_prefix(&todos, "nope") {
            Err(err) => err,
            Ok(_) => panic!("无匹配前缀应报错"),
        };
        assert!(err.message.contains("未找到"));
        // 空前缀
        assert!(match_todo_by_prefix(&todos, "  ").is_err());
    }

    #[test]
    fn match_todo_by_prefix_lists_at_most_five_candidates() {
        let todos: Vec<TodoSnapshot> = (0..7)
            .map(|index| sample_todo(&format!("same{index:04}00000"), &format!("任务{index}")))
            .collect();
        let err = match match_todo_by_prefix(&todos, "same") {
            Err(err) => err,
            Ok(_) => panic!("多个匹配应报错"),
        };
        assert!(err.message.contains("#same0000"));
        assert!(err.message.contains("#same0004"));
        assert!(!err.message.contains("#same0005"));
        assert!(err.message.contains("另有 2 个匹配"));
    }

    #[test]
    fn format_todo_list_filters_archived_and_shows_status_due() {
        let mut archived = sample_todo("arch00000000", "归档任务");
        archived.archived = true;
        let mut done = sample_todo("done00000000", "完成任务");
        done.completed = true;
        done.due_at = None;
        let pending = sample_todo("pend00000000", "待办任务");

        let text = format_todo_list(&[archived, done, pending], None);
        assert!(!text.contains("归档任务"));
        assert!(text.contains("已完成"));
        assert!(text.contains("未完成"));
        assert!(text.contains("#done0000"));
        assert!(text.contains("#pend0000"));
        assert!(text.contains("完成任务"));
        assert!(text.contains("待办任务"));
        // 命令回复中的 due 使用原始字符串
        assert!(text.contains("截止：2026-12-31T09:00:00+08:00"));

        let empty = format_todo_list(&[], Some("g1"));
        assert!(empty.contains("g1"));
        assert!(empty.contains("没有未归档"));
    }

    #[test]
    fn format_groups_lists_id_name_role_and_empty_hint() {
        let context = context_with_groups(vec![group("g1", "一组"), group("g2", "二组")]);
        let text = format_groups(&context);
        assert!(text.contains("g1: 一组（member）"));
        assert!(text.contains("g2: 二组（member）"));

        let empty = context_with_groups(Vec::new());
        assert!(format_groups(&empty).contains("没有可用的任务组"));
    }

    #[test]
    fn format_available_targets_includes_targets_and_self() {
        let mut context = context_with_groups(vec![]);
        context.targets = vec![
            TodoContextTarget {
                group_id: "g1".to_string(),
                user_id: "2".to_string(),
                username: "bob".to_string(),
                matrix_user_id: "@bob:example.org".to_string(),
            },
            TodoContextTarget {
                group_id: "g2".to_string(),
                user_id: "3".to_string(),
                username: "carol".to_string(),
                matrix_user_id: "@carol:example.org".to_string(),
            },
        ];
        let text = format_available_targets(&context, "g1", "@alice:example.org");
        assert!(text.contains("bob（@bob:example.org）"));
        assert!(text.contains("alice（@alice:example.org）"));
        // 其他组的成员不应出现在可用目标列表中
        assert!(!text.contains("carol"));
    }

    #[test]
    fn format_available_targets_filters_by_group_and_dedups_self() {
        let mut context = context_with_groups(vec![]);
        context.targets = vec![
            TodoContextTarget {
                group_id: "g1".to_string(),
                user_id: "2".to_string(),
                username: "bob".to_string(),
                matrix_user_id: "@bob:example.org".to_string(),
            },
            TodoContextTarget {
                group_id: "g2".to_string(),
                user_id: "3".to_string(),
                username: "carol".to_string(),
                matrix_user_id: "@carol:example.org".to_string(),
            },
            // 所选组里已经包含自己时不重复补上
            TodoContextTarget {
                group_id: "g2".to_string(),
                user_id: "1".to_string(),
                username: "alice".to_string(),
                matrix_user_id: "@alice:example.org".to_string(),
            },
        ];

        let g1 = format_available_targets(&context, "g1", "@alice:example.org");
        assert!(g1.contains("bob（@bob:example.org）"));
        assert!(g1.contains("alice（@alice:example.org）"));
        assert!(!g1.contains("carol"));

        let g2 = format_available_targets(&context, "g2", "@alice:example.org");
        assert!(g2.contains("carol（@carol:example.org）"));
        assert!(g2.contains("alice（@alice:example.org）"));
        assert!(!g2.contains("bob"));
        // 自己只出现一次（按完整条目匹配，避免 Matrix ID 中的 alice 干扰计数）
        assert_eq!(g2.matches("alice（@alice:example.org）").count(), 1);

        // 所选组没有成员且无绑定时回退为（无）
        let empty = TodoContext {
            linked: true,
            user: None,
            groups: Vec::new(),
            targets: Vec::new(),
        };
        assert_eq!(
            format_available_targets(&empty, "g1", "@alice:example.org"),
            "（无）"
        );
    }

    #[test]
    fn truncate_text_respects_char_boundary() {
        assert_eq!(truncate_text("短文本", 10), "短文本");
        let truncated = truncate_text("一二三四五", 3);
        assert_eq!(truncated, "一二…");
        assert_eq!(truncated.chars().count(), 3);
    }
}
