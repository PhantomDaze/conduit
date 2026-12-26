//! Appservice 注册校验与独占命名空间冲突检测。
//!
//! Matrix 规范要求 homeserver 在注册 appservice 时校验基本字段，并拒绝不同
//! appservice 之间互相冲突的独占命名空间。任意 POSIX 正则的交集是否为空在
//! 一般情况下是不可判定的，因此这里采用“保守的最佳努力”策略：
//! 只有当两个正则都能匹配某个具体 witness 字符串时才判定冲突（不会误杀），
//! 对于特别复杂的表达式可能漏判，这是有意为之的折中。

use std::collections::BTreeMap;

use regex::Regex;
use ruma::{
    ServerName, UserId,
    api::appservice::{Namespace, Registration},
};
use tracing::warn;

use crate::{Error, Result};

use super::{NamespaceRegex, RegistrationInfo};

fn invalid_param(message: &'static str) -> Error {
    Error::BadRequest(ruma::api::error::ErrorKind::InvalidParam, message)
}

/// 校验并返回去掉首尾空白的 appservice URL。
///
/// URL 必须是非空的合法 http/https URL 且包含 host。
pub(crate) fn validate_appservice_url(url: &str) -> std::result::Result<&str, &'static str> {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return Err("Appservice url cannot be empty.");
    }

    let parsed = reqwest::Url::parse(trimmed)
        .map_err(|_| "Invalid appservice url: must be a valid http or https URL with a host.")?;

    if !matches!(parsed.scheme(), "http" | "https") {
        return Err("Invalid appservice url: only http and https URLs are supported.");
    }

    if parsed.host_str().is_none_or(|host| host.is_empty()) {
        return Err("Invalid appservice url: must include a host.");
    }

    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err("Invalid appservice url: must not contain a query string or fragment.");
    }

    Ok(trimmed)
}

/// 校验注册字段，并在合法时规范化 URL（去除首尾空白）。
///
/// 该函数不访问全局 services，便于单元测试。
pub(crate) fn validate_registration(
    registration: &mut Registration,
    server_name: &ServerName,
) -> Result<()> {
    if registration.id.trim().is_empty() {
        return Err(invalid_param("Appservice id cannot be empty."));
    }

    if registration.as_token.trim().is_empty() {
        return Err(invalid_param("Appservice as_token cannot be empty."));
    }

    if registration.hs_token.trim().is_empty() {
        return Err(invalid_param("Appservice hs_token cannot be empty."));
    }

    if registration.sender_localpart.trim().is_empty() {
        return Err(invalid_param(
            "Appservice sender_localpart cannot be empty.",
        ));
    }

    // sender_localpart 必须是纯 localpart，不能带 `@` 或 `:server`；
    // 并确认解析后的用户确为本服务器且 localpart 与输入一致。
    if registration.sender_localpart.contains('@') || registration.sender_localpart.contains(':') {
        return Err(invalid_param(
            "Invalid appservice sender_localpart: must be a localpart without '@' or ':'.",
        ));
    }
    match UserId::parse_with_server_name(registration.sender_localpart.as_str(), server_name) {
        Ok(user_id)
            if user_id.server_name() == server_name
                && user_id.localpart() == registration.sender_localpart =>
        {}
        _ => {
            return Err(invalid_param(
                "Invalid appservice sender_localpart: cannot be parsed as a local user ID.",
            ));
        }
    }

    if let Some(url) = registration.url.clone() {
        let trimmed = validate_appservice_url(&url).map_err(|message| {
            warn!(
                id = %registration.id,
                url = %url,
                "Appservice registration has an invalid url"
            );
            invalid_param(message)
        })?;
        // 保存 trim 后的 URL，避免后续构造请求时出现空白字符问题
        registration.url = Some(trimmed.to_owned());
    }

    Ok(())
}

/// 编译注册信息中的命名空间正则。
///
/// 正则编译失败时返回清晰的 InvalidParam 错误。
pub(crate) fn build_registration_info(registration: &Registration) -> Result<RegistrationInfo> {
    let users = compile_namespace(registration, "users", &registration.namespaces.users)?;
    let aliases = compile_namespace(registration, "aliases", &registration.namespaces.aliases)?;
    let rooms = compile_namespace(registration, "rooms", &registration.namespaces.rooms)?;

    Ok(RegistrationInfo {
        registration: registration.clone(),
        users,
        aliases,
        rooms,
    })
}

fn compile_namespace(
    registration: &Registration,
    kind: &'static str,
    namespaces: &[Namespace],
) -> Result<NamespaceRegex> {
    NamespaceRegex::try_from(namespaces.to_vec()).map_err(|error| {
        warn!(
            id = %registration.id,
            namespace = kind,
            "Invalid appservice namespace regex: {error}"
        );
        invalid_param(match kind {
            "users" => "Invalid regular expression in appservice users namespace.",
            "aliases" => "Invalid regular expression in appservice aliases namespace.",
            _ => "Invalid regular expression in appservice rooms namespace.",
        })
    })
}

/// 检查新注册与已有注册之间的 token 与独占命名空间冲突。
///
/// 同一个 id 的重复注册视为替换，不会与自身冲突。
pub(crate) fn check_registration_conflicts(
    candidate: &Registration,
    existing: &BTreeMap<String, RegistrationInfo>,
    server_name: &ServerName,
) -> Result<()> {
    for (existing_id, info) in existing {
        if existing_id == &candidate.id {
            continue;
        }

        if info.registration.as_token == candidate.as_token {
            warn!(
                candidate_id = %candidate.id,
                existing_id = %existing_id,
                "Appservice as_token conflicts with an existing appservice"
            );
            return Err(invalid_param(
                "Appservice as_token is already in use by another appservice.",
            ));
        }
    }

    let candidate_users = NamespaceRegex::try_from(candidate.namespaces.users.clone()).map_err(
        |_| invalid_param("Invalid regular expression in appservice users namespace."),
    )?;
    let candidate_sender = UserId::parse_with_server_name(
        candidate.sender_localpart.as_str(),
        server_name,
    )
    .ok();

    for (existing_id, info) in existing {
        if existing_id == &candidate.id {
            continue;
        }

        // 每个 appservice 隐含的 sender_localpart 用户也属于其 users 命名空间：
        // 已有的独占 users 命名空间不能覆盖候选的 sender 用户，反之亦然。
        if let Some(candidate_sender) = &candidate_sender
            && info.users.is_exclusive_match(candidate_sender.as_str())
        {
            warn!(
                candidate_id = %candidate.id,
                existing_id = %existing_id,
                user_id = %candidate_sender,
                "Appservice implicit sender user conflicts with existing exclusive users namespace"
            );
            return Err(invalid_param(
                "Appservice exclusive users namespace conflicts with another appservice.",
            ));
        }
        if let Ok(existing_sender) = UserId::parse_with_server_name(
            info.registration.sender_localpart.as_str(),
            server_name,
        ) && candidate_users.is_exclusive_match(existing_sender.as_str())
        {
            warn!(
                candidate_id = %candidate.id,
                existing_id = %existing_id,
                user_id = %existing_sender,
                "Appservice exclusive users namespace conflicts with existing sender user"
            );
            return Err(invalid_param(
                "Appservice exclusive users namespace conflicts with another appservice.",
            ));
        }

        check_namespace_conflict(
            candidate,
            existing_id,
            "users",
            &candidate.namespaces.users,
            &info.registration.namespaces.users,
        )?;
        check_namespace_conflict(
            candidate,
            existing_id,
            "aliases",
            &candidate.namespaces.aliases,
            &info.registration.namespaces.aliases,
        )?;
        check_namespace_conflict(
            candidate,
            existing_id,
            "rooms",
            &candidate.namespaces.rooms,
            &info.registration.namespaces.rooms,
        )?;
    }

    Ok(())
}

fn check_namespace_conflict(
    candidate: &Registration,
    existing_id: &str,
    kind: &'static str,
    candidate_namespaces: &[Namespace],
    existing_namespaces: &[Namespace],
) -> Result<()> {
    let Some((candidate_regex, existing_regex)) =
        find_exclusive_namespace_conflict(candidate_namespaces, existing_namespaces)
    else {
        return Ok(());
    };

    warn!(
        candidate_id = %candidate.id,
        existing_id = %existing_id,
        namespace = kind,
        candidate_regex = %candidate_regex,
        existing_regex = %existing_regex,
        "Appservice exclusive namespace conflicts with an existing appservice"
    );

    Err(invalid_param(match kind {
        "users" => "Appservice exclusive users namespace conflicts with another appservice.",
        "aliases" => "Appservice exclusive aliases namespace conflicts with another appservice.",
        _ => "Appservice exclusive rooms namespace conflicts with another appservice.",
    }))
}

/// 在两组命名空间之间查找独占冲突，返回冲突的正则对。
///
/// 规则：只要任意一方的该命名空间声明为 exclusive，且两个正则存在交集，
/// 就认为冲突；双方均为 non-exclusive 时允许重叠。
pub(crate) fn find_exclusive_namespace_conflict<'a>(
    candidate: &'a [Namespace],
    existing: &'a [Namespace],
) -> Option<(&'a str, &'a str)> {
    for candidate_ns in candidate {
        for existing_ns in existing {
            if !(candidate_ns.exclusive || existing_ns.exclusive) {
                continue;
            }

            if regexes_overlap(&candidate_ns.regex, &existing_ns.regex) {
                return Some((candidate_ns.regex.as_str(), existing_ns.regex.as_str()));
            }
        }
    }

    None
}

/// 判断两个正则是否存在交集（保守最佳努力）。
///
/// 完全相同的正则直接判定重叠；否则从两个正则生成若干 witness 样本，
/// 只要存在某个样本同时被两个正则匹配，就确定交集非空。
pub(crate) fn regexes_overlap(first: &str, second: &str) -> bool {
    if first == second {
        return true;
    }

    let first_re = match Regex::new(first) {
        Ok(re) => re,
        Err(_) => return false,
    };
    let second_re = match Regex::new(second) {
        Ok(re) => re,
        Err(_) => return false,
    };

    let mut witnesses = generate_witnesses(first);
    witnesses.extend(generate_witnesses(second));
    // 把正则源码本身也作为字面量候选，可覆盖 "foo" 与 ".*" 之类的组合
    witnesses.push(first.to_owned());
    witnesses.push(second.to_owned());

    witnesses
        .iter()
        .any(|witness| first_re.is_match(witness) && second_re.is_match(witness))
}

const MAX_WITNESSES: usize = 64;
const FILLERS: [&str; 3] = ["a", "x", "0"];

/// 从正则表达式生成有限个可匹配的 witness 字符串。
fn generate_witnesses(pattern: &str) -> Vec<String> {
    let mut parser = Parser::new(pattern);
    let node = parser.parse_alt();
    let mut witnesses = expand(&node);

    // 解析器未覆盖的语法使用简单剥离启发式兜底
    witnesses.push(strip_regex_meta(pattern));
    witnesses.push(pattern.to_owned());

    witnesses.sort();
    witnesses.dedup();
    witnesses.truncate(MAX_WITNESSES * 2);
    witnesses
}

/// 简化的正则 AST，用于生成 witness。
#[derive(Debug, Clone)]
enum Node {
    Empty,
    Literal(String),
    Dot,
    Class(Vec<String>),
    Seq(Vec<Node>),
    Alt(Vec<Node>),
    Repeat {
        node: Box<Node>,
        min: usize,
        max: Option<usize>,
    },
}

struct Parser {
    chars: Vec<char>,
    pos: usize,
}

impl Parser {
    fn new(pattern: &str) -> Self {
        Self {
            chars: pattern.chars().collect(),
            pos: 0,
        }
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn next(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += 1;
        Some(c)
    }

    fn parse_alt(&mut self) -> Node {
        let mut branches = vec![self.parse_seq()];
        while self.peek() == Some('|') {
            self.pos += 1;
            branches.push(self.parse_seq());
        }

        if branches.len() == 1 {
            branches.pop().expect("branches is not empty")
        } else {
            Node::Alt(branches)
        }
    }

    fn parse_seq(&mut self) -> Node {
        let mut items = Vec::new();
        while let Some(c) = self.peek() {
            if c == ')' || c == '|' {
                break;
            }

            if let Some(atom) = self.parse_atom() {
                let node = self.parse_quantifier(atom);
                items.push(node);
            } else {
                // 跳过未知/无法识别的字符，避免死循环
                self.pos += 1;
            }
        }

        match items.len() {
            0 => Node::Empty,
            1 => items.pop().expect("items has one element"),
            _ => Node::Seq(items),
        }
    }

    fn parse_atom(&mut self) -> Option<Node> {
        let c = self.peek()?;
        match c {
            '(' => {
                self.pos += 1;
                let inner = self.parse_alt();
                if self.peek() == Some(')') {
                    self.pos += 1;
                }
                Some(inner)
            }
            '[' => Some(self.parse_class()),
            '\\' => {
                self.pos += 1;
                match self.next() {
                    Some('d') => Some(Node::Literal("0".to_owned())),
                    Some('w') | Some('D') | Some('S') => Some(Node::Literal("a".to_owned())),
                    Some('W') => Some(Node::Literal("!".to_owned())),
                    Some('s') => Some(Node::Literal(" ".to_owned())),
                    Some('b') | Some('B') => Some(Node::Empty),
                    Some(other) => Some(Node::Literal(other.to_string())),
                    None => Some(Node::Empty),
                }
            }
            '^' | '$' => {
                self.pos += 1;
                Some(Node::Empty)
            }
            '.' => {
                self.pos += 1;
                Some(Node::Dot)
            }
            ')' | '|' => None,
            // 出现在原子位置的量词视为字面量，保持解析推进
            '*' | '+' | '?' | '{' | '}' => {
                self.pos += 1;
                Some(Node::Literal(c.to_string()))
            }
            other => {
                self.pos += 1;
                Some(Node::Literal(other.to_string()))
            }
        }
    }

    fn parse_quantifier(&mut self, atom: Node) -> Node {
        let node = match self.peek() {
            Some('*') => {
                self.pos += 1;
                Node::Repeat {
                    node: Box::new(atom),
                    min: 0,
                    max: None,
                }
            }
            Some('+') => {
                self.pos += 1;
                Node::Repeat {
                    node: Box::new(atom),
                    min: 1,
                    max: None,
                }
            }
            Some('?') => {
                self.pos += 1;
                Node::Repeat {
                    node: Box::new(atom),
                    min: 0,
                    max: Some(1),
                }
            }
            Some('{') => {
                if let Some((min, max, consumed)) = self.try_parse_braced_quantifier() {
                    self.pos += consumed;
                    Node::Repeat {
                        node: Box::new(atom),
                        min,
                        max,
                    }
                } else {
                    return atom;
                }
            }
            _ => return atom,
        };

        // 忽略懒惰/占有量词后缀 (? / +)
        if matches!(self.peek(), Some('?') | Some('+')) {
            self.pos += 1;
        }

        node
    }

    fn try_parse_braced_quantifier(&self) -> Option<(usize, Option<usize>, usize)> {
        // self.pos 指向 '{'
        let mut end = self.pos + 1;
        while end < self.chars.len() && self.chars[end] != '}' {
            end += 1;
        }
        if end >= self.chars.len() {
            return None;
        }

        let content: String = self.chars[self.pos + 1..end].iter().collect();
        let consumed = end - self.pos + 1;

        if let Some((min_part, max_part)) = content.split_once(',') {
            let min = min_part.trim().parse::<usize>().ok()?;
            let max = if max_part.trim().is_empty() {
                None
            } else {
                Some(max_part.trim().parse::<usize>().ok()?)
            };
            Some((min, max, consumed))
        } else {
            let count = content.trim().parse::<usize>().ok()?;
            Some((count, Some(count), consumed))
        }
    }

    fn parse_class(&mut self) -> Node {
        // self.pos 指向 '['
        self.pos += 1;
        let mut content = String::new();
        let mut escaped = false;

        while let Some(c) = self.next() {
            if escaped {
                content.push('\\');
                content.push(c);
                escaped = false;
                continue;
            }
            if c == '\\' {
                escaped = true;
                continue;
            }
            if c == ']' && !content.is_empty() {
                break;
            }
            content.push(c);
        }

        let full = format!("[{content}]");
        let candidates = class_candidates(&content, &full);
        Node::Class(if candidates.is_empty() {
            vec!["a".to_owned()]
        } else {
            candidates
        })
    }
}

fn class_candidates(content: &str, full: &str) -> Vec<String> {
    let class_re = Regex::new(&format!("^(?:{full})$")).ok();
    let mut raw = Vec::new();

    if !content.starts_with('^') {
        let chars: Vec<char> = content.chars().collect();
        let mut i = 0;
        while i < chars.len() {
            let c = chars[i];
            if c == '\\' && i + 1 < chars.len() {
                let next = chars[i + 1];
                let literal = match next {
                    'd' => Some("0"),
                    'w' => Some("a"),
                    's' => Some(" "),
                    'D' => Some("a"),
                    'W' => Some("!"),
                    'S' => Some("a"),
                    _ => None,
                };
                raw.push(literal.map_or_else(|| next.to_string(), str::to_owned));
                i += 2;
                continue;
            }

            if i + 2 < chars.len() && chars[i + 1] == '-' {
                raw.push(c.to_string());
                i += 3;
                continue;
            }

            if !matches!(
                c,
                '^' | '$' | '.' | '|' | '(' | ')' | '?' | '*' | '+' | '{' | '}' | '[' | ']'
            ) {
                raw.push(c.to_string());
            }
            i += 1;
        }
    }

    for preferred in [
        "a", "x", "0", "1", "_", "-", "A", "Z", "9", "@", "#", "!", ".", ":",
    ] {
        raw.push(preferred.to_owned());
    }

    let mut result = Vec::new();
    for candidate in raw {
        if result.contains(&candidate) {
            continue;
        }
        let matches = class_re
            .as_ref()
            .is_none_or(|re| re.is_match(&candidate));
        if matches {
            result.push(candidate);
            if result.len() >= 3 {
                break;
            }
        }
    }

    result
}

fn expand(node: &Node) -> Vec<String> {
    let mut out = Vec::new();
    expand_into(node, &mut out);
    out.truncate(MAX_WITNESSES);
    out
}

fn expand_into(node: &Node, out: &mut Vec<String>) {
    if out.len() >= MAX_WITNESSES {
        return;
    }

    match node {
        Node::Empty => out.push(String::new()),
        Node::Literal(s) => out.push(s.clone()),
        Node::Dot => {
            for filler in FILLERS {
                if out.len() >= MAX_WITNESSES {
                    break;
                }
                out.push(filler.to_owned());
            }
        }
        Node::Class(candidates) => {
            for candidate in candidates {
                if out.len() >= MAX_WITNESSES {
                    break;
                }
                out.push(candidate.clone());
            }
        }
        Node::Seq(items) => {
            let mut acc = vec![String::new()];
            for item in items {
                let variants = expand(item);
                let mut next = Vec::new();
                'outer: for prefix in &acc {
                    for variant in &variants {
                        next.push(format!("{prefix}{variant}"));
                        if next.len() >= MAX_WITNESSES {
                            break 'outer;
                        }
                    }
                }
                acc = next;
                if acc.is_empty() {
                    return;
                }
            }
            for value in acc {
                if out.len() >= MAX_WITNESSES {
                    break;
                }
                out.push(value);
            }
        }
        Node::Alt(branches) => {
            for branch in branches {
                if out.len() >= MAX_WITNESSES {
                    break;
                }
                let mut temp = Vec::new();
                expand_into(branch, &mut temp);
                for value in temp {
                    if out.len() >= MAX_WITNESSES {
                        break;
                    }
                    out.push(value);
                }
            }
        }
        Node::Repeat { node, min, max } => {
            let mut counts = Vec::new();
            for extra in 0..=2usize {
                let count = min.saturating_add(extra);
                if max.is_none_or(|max| count <= max) {
                    counts.push(count);
                }
            }
            if let Some(max_count) = *max
                && !counts.contains(&max_count)
                && max_count >= *min
                && max_count <= min.saturating_add(4)
            {
                counts.push(max_count);
            }

            for count in counts {
                let mut acc = vec![String::new()];
                for _ in 0..count {
                    let variants = expand(node);
                    let mut next = Vec::new();
                    'outer: for prefix in &acc {
                        for variant in &variants {
                            next.push(format!("{prefix}{variant}"));
                            if next.len() >= MAX_WITNESSES {
                                break 'outer;
                            }
                        }
                    }
                    acc = next;
                    if acc.is_empty() {
                        break;
                    }
                }

                for value in acc {
                    if out.len() >= MAX_WITNESSES {
                        break;
                    }
                    out.push(value);
                }
            }
        }
    }
}

/// 无法解析的复杂正则的兜底：粗暴移除常见元字符，得到近似字面量。
fn strip_regex_meta(pattern: &str) -> String {
    let mut out = String::new();
    let mut chars = pattern.chars().peekable();

    while let Some(c) = chars.next() {
        match c {
            '^' | '$' => {}
            '\\' => match chars.next() {
                Some('d') => out.push('0'),
                Some('w') | Some('D') | Some('W') | Some('S') => out.push('a'),
                Some('s') => out.push(' '),
                Some('b') | Some('B') | None => {}
                Some(other) => out.push(other),
            },
            '.' => {
                if !matches!(chars.peek(), Some('*') | Some('+') | Some('?')) {
                    out.push('a');
                }
            }
            '*' | '+' | '?' | '{' | '}' | '(' | ')' | '|' => {}
            '[' => {
                let mut escaped = false;
                for inner in chars.by_ref() {
                    if escaped {
                        out.push(inner);
                        break;
                    }
                    if inner == '\\' {
                        escaped = true;
                    } else if inner == ']' {
                        break;
                    } else if inner != '^' {
                        out.push(inner);
                        break;
                    }
                }
            }
            other => out.push(other),
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use ruma::{
        ServerName,
        api::appservice::{Namespace, Namespaces, Registration, RegistrationInit},
        server_name,
    };

    use super::*;

    fn server_name() -> &'static ServerName {
        server_name!("example.org")
    }

    fn make_registration(
        id: &str,
        url: Option<&str>,
        as_token: &str,
        users: Vec<Namespace>,
    ) -> Registration {
        let mut namespaces = Namespaces::new();
        namespaces.users = users;
        Registration::from(RegistrationInit {
            id: id.to_owned(),
            url: url.map(str::to_owned),
            as_token: as_token.to_owned(),
            hs_token: "hs_token".to_owned(),
            sender_localpart: "irc".to_owned(),
            namespaces,
            rate_limited: None,
            protocols: Some(vec!["irc".to_owned()]),
        })
    }

    fn exclusive(regex: &str) -> Namespace {
        Namespace::new(true, regex.to_owned())
    }

    fn non_exclusive(regex: &str) -> Namespace {
        Namespace::new(false, regex.to_owned())
    }

    fn existing_map(registrations: Vec<Registration>) -> BTreeMap<String, RegistrationInfo> {
        registrations
            .into_iter()
            .map(|registration| {
                let id = registration.id.clone();
                let info = build_registration_info(&registration).expect("valid registration");
                (id, info)
            })
            .collect()
    }

    #[test]
    fn valid_registration_passes() {
        let mut registration = make_registration(
            "bridge",
            Some("  https://bridge.example.org/appservice  "),
            "as_token",
            vec![exclusive("@irc_.*:example.org")],
        );

        validate_registration(&mut registration, server_name()).expect("valid registration");
        assert_eq!(
            registration.url.as_deref(),
            Some("https://bridge.example.org/appservice")
        );
        let info = build_registration_info(&registration).expect("valid regexes");
        assert!(info.users.is_match("@irc_alice:example.org"));
    }

    #[test]
    fn empty_url_is_rejected() {
        for url in ["", "   "] {
            let mut registration =
                make_registration("bridge", Some(url), "as_token", Vec::new());
            let error = validate_registration(&mut registration, server_name())
                .expect_err("empty url should be rejected");
            assert!(matches!(
                error,
                Error::BadRequest(ruma::api::error::ErrorKind::InvalidParam, _)
            ));
        }
    }

    #[test]
    fn non_http_url_is_rejected() {
        for url in ["ftp://example.org", "not a url", "http://", "://missing-scheme"] {
            let mut registration =
                make_registration("bridge", Some(url), "as_token", Vec::new());
            let error = validate_registration(&mut registration, server_name())
                .expect_err("invalid url should be rejected");
            assert!(matches!(
                error,
                Error::BadRequest(ruma::api::error::ErrorKind::InvalidParam, _)
            ));
        }
    }

    #[test]
    fn url_with_query_or_fragment_is_rejected() {
        for url in [
            "https://bridge.example.org/app?token=x",
            "https://bridge.example.org/app?",
            "https://bridge.example.org/app#frag",
            "https://bridge.example.org/app#",
        ] {
            let mut registration =
                make_registration("bridge", Some(url), "as_token", Vec::new());
            let error = validate_registration(&mut registration, server_name())
                .expect_err("url with query/fragment should be rejected");
            assert!(matches!(
                error,
                Error::BadRequest(ruma::api::error::ErrorKind::InvalidParam, _)
            ));
        }
    }

    #[test]
    fn sender_localpart_must_be_pure_localpart() {
        for localpart in ["@alice:example.org", "@alice", "alice:example.org", ":alice"] {
            let mut registration = make_registration(
                "bridge",
                Some("https://bridge.example.org"),
                "as_token",
                Vec::new(),
            );
            registration.sender_localpart = localpart.to_owned();
            let error = validate_registration(&mut registration, server_name())
                .expect_err("full or remote user id should be rejected");
            assert!(matches!(
                error,
                Error::BadRequest(ruma::api::error::ErrorKind::InvalidParam, _)
            ));
        }
    }

    #[test]
    fn missing_or_invalid_required_fields_are_rejected() {
        let cases: Vec<Box<dyn Fn(&mut Registration)>> = vec![
            Box::new(|r| r.id.clear()),
            Box::new(|r| r.as_token = "   ".to_owned()),
            Box::new(|r| r.hs_token.clear()),
            Box::new(|r| r.sender_localpart.clear()),
            Box::new(|r| r.sender_localpart = "bad:local".to_owned()),
        ];

        for mutate in cases {
            let mut registration = make_registration(
                "bridge",
                Some("https://example.org"),
                "as_token",
                Vec::new(),
            );
            mutate(&mut registration);
            assert!(validate_registration(&mut registration, server_name()).is_err());
        }
    }

    #[test]
    fn invalid_namespace_regex_is_rejected() {
        let registration = make_registration(
            "bridge",
            Some("https://example.org"),
            "as_token",
            vec![exclusive("@irc_[")],
        );
        let error = build_registration_info(&registration).expect_err("invalid regex");
        assert!(matches!(
            error,
            Error::BadRequest(ruma::api::error::ErrorKind::InvalidParam, _)
        ));
    }

    #[test]
    fn duplicate_as_token_across_appservices_is_rejected() {
        let existing = make_registration(
            "other",
            Some("https://other.example.org"),
            "shared-token",
            Vec::new(),
        );
        let candidate = make_registration(
            "bridge",
            Some("https://bridge.example.org"),
            "shared-token",
            Vec::new(),
        );

        let error = check_registration_conflicts(&candidate, &existing_map(vec![existing]), server_name())
            .expect_err("duplicate as_token should conflict");
        assert!(matches!(
            error,
            Error::BadRequest(ruma::api::error::ErrorKind::InvalidParam, _)
        ));
    }

    #[test]
    fn same_id_replacement_may_keep_token() {
        let existing = make_registration(
            "bridge",
            Some("https://bridge.example.org"),
            "shared-token",
            vec![exclusive("@irc_.*:example.org")],
        );
        let candidate = make_registration(
            "bridge",
            Some("https://bridge.example.org"),
            "shared-token",
            vec![exclusive("@irc_.*:example.org")],
        );

        check_registration_conflicts(&candidate, &existing_map(vec![existing]), server_name())
            .expect("replacing same id is allowed");
    }

    #[test]
    fn exclusive_namespace_conflicts_are_rejected() {
        let existing = make_registration(
            "existing",
            Some("https://existing.example.org"),
            "token-a",
            vec![exclusive("@irc_.*:example.org")],
        );
        let map = existing_map(vec![existing]);

        // 精确重复
        let candidate = make_registration(
            "candidate",
            Some("https://candidate.example.org"),
            "token-b",
            vec![exclusive("@irc_.*:example.org")],
        );
        assert!(check_registration_conflicts(&candidate, &map, server_name()).is_err());

        // 常见 .* / 字符类交集
        let candidate = make_registration(
            "candidate",
            Some("https://candidate.example.org"),
            "token-b",
            vec![exclusive("@irc_[a-z]+:example.org")],
        );
        assert!(check_registration_conflicts(&candidate, &map, server_name()).is_err());

        // 不重叠的命名空间允许通过
        let candidate = make_registration(
            "candidate",
            Some("https://candidate.example.org"),
            "token-b",
            vec![exclusive("@slack_.*:example.org")],
        );
        assert!(check_registration_conflicts(&candidate, &map, server_name()).is_ok());
    }

    #[test]
    fn implicit_sender_user_conflicts_with_exclusive_namespace() {
        // 已有独占 users 命名空间覆盖候选的 sender_localpart
        let existing = make_registration(
            "existing",
            Some("https://existing.example.org"),
            "token-a",
            vec![exclusive("@_irc_.*:example.org")],
        );
        let mut candidate = make_registration(
            "candidate",
            Some("https://candidate.example.org"),
            "token-b",
            Vec::new(),
        );
        candidate.sender_localpart = "_irc_b".to_owned();
        assert!(check_registration_conflicts(
            &candidate,
            &existing_map(vec![existing]),
            server_name()
        )
        .is_err());

        // 候选独占 users 命名空间覆盖已有 appservice 的 sender_localpart
        let mut existing = make_registration(
            "existing",
            Some("https://existing.example.org"),
            "token-a",
            Vec::new(),
        );
        existing.sender_localpart = "_irc_a".to_owned();
        let candidate = make_registration(
            "candidate",
            Some("https://candidate.example.org"),
            "token-b",
            vec![exclusive("@_irc_.*:example.org")],
        );
        assert!(check_registration_conflicts(
            &candidate,
            &existing_map(vec![existing]),
            server_name()
        )
        .is_err());
    }

    #[test]
    fn non_exclusive_namespaces_may_overlap() {
        let existing = make_registration(
            "existing",
            Some("https://existing.example.org"),
            "token-a",
            vec![non_exclusive("@irc_.*:example.org")],
        );
        let candidate = make_registration(
            "candidate",
            Some("https://candidate.example.org"),
            "token-b",
            vec![non_exclusive("@irc_.*:example.org")],
        );
        assert!(check_registration_conflicts(&candidate, &existing_map(vec![existing]), server_name()).is_ok());
    }

    #[test]
    fn regex_overlap_heuristics() {
        assert!(regexes_overlap("@irc_.*", "@irc_.*"));
        assert!(regexes_overlap("@irc_.*", "@irc_[a-z]+"));
        assert!(regexes_overlap("@irc_.*:example.org", "@.*:example.org"));
        assert!(regexes_overlap("!room_\\d+", "!room_1"));
        assert!(!regexes_overlap("@irc_.*:example.org", "@slack_.*:example.org"));
        assert!(!regexes_overlap("!room_[0-9]+", "!room_[a-z]+"));
    }
}
