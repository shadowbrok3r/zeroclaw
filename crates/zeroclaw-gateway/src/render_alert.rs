//! Markers for the `file:` lines of a render-complete alert, added to the alert turn's final reply.

use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use zeroclaw_providers::{ChatMessage, ConversationMessage};

/// First-line prefix of a comfy-gen render-complete alert.
pub(crate) const ALERT_HEADER: &str = "[comfy-gen] finished:";

/// Most `file:` lines read from one alert.
const MAX_ALERTED_FILES: usize = 32;

const VIDEO_EXTENSIONS: [&str; 4] = ["mp4", "webm", "mov", "mkv"];
const IMAGE_EXTENSIONS: [&str; 5] = ["png", "jpg", "jpeg", "webp", "gif"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MediaKind {
    Image,
    Video,
}

impl MediaKind {
    fn opener(self) -> &'static str {
        match self {
            Self::Image => "[IMAGE:",
            Self::Video => "[VIDEO:",
        }
    }

    fn of(path: &Path) -> Option<Self> {
        let ext = path.extension()?.to_str()?.to_ascii_lowercase();
        if VIDEO_EXTENSIONS.contains(&ext.as_str()) {
            Some(Self::Video)
        } else if IMAGE_EXTENSIONS.contains(&ext.as_str()) {
            Some(Self::Image)
        } else {
            None
        }
    }
}

/// One deliverable file an alert names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AlertedFile {
    pub path: String,
    pub kind: MediaKind,
}

impl AlertedFile {
    fn marker(&self) -> String {
        format!("{}{}]", self.kind.opener(), self.path)
    }
}

/// The `file:` lines of an alert, split into deliverable files and refused paths.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct AlertFiles {
    pub files: Vec<AlertedFile>,
    pub refused: Vec<String>,
}

/// True when the message's first line starts with [`ALERT_HEADER`].
pub(crate) fn is_alert(content: &str) -> bool {
    content
        .lines()
        .next()
        .is_some_and(|line| line.trim_start().starts_with(ALERT_HEADER))
}

/// The roots alerted files may live under: the agent workspace and the session's comfy-jobs outputs.
pub(crate) fn delivery_roots(
    config: &zeroclaw_config::schema::Config,
    agent_alias: &str,
    session_key: &str,
) -> Vec<PathBuf> {
    let jobs_root = std::env::var_os("CG_JOBS_DIR")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .unwrap_or_else(|| config.install_root_dir().join("comfy-jobs"));
    vec![
        config.agent_workspace_dir(agent_alias),
        session_job_outputs(&jobs_root, session_key),
    ]
}

/// `<jobs root>/records/<sha256(session key)>/outputs`, where comfy-gen caches a session's renders.
fn session_job_outputs(jobs_root: &Path, session_key: &str) -> PathBuf {
    jobs_root
        .join("records")
        .join(format!("{:x}", Sha256::digest(session_key.as_bytes())))
        .join("outputs")
}

/// The media kind of `path` when it is an existing regular file, already canonical, under one of `roots`.
fn deliverable(path: &str, roots: &[PathBuf]) -> Option<MediaKind> {
    let path = Path::new(path);
    if !path.is_absolute() {
        return None;
    }
    let kind = MediaKind::of(path)?;
    let canonical = path.canonicalize().ok()?;
    if canonical != path || !std::fs::symlink_metadata(&canonical).ok()?.is_file() {
        return None;
    }
    roots
        .iter()
        .filter_map(|root| root.canonicalize().ok())
        .any(|root| canonical.starts_with(root))
        .then_some(kind)
}

/// Deliverable `file:` lines of an alert message, in alert order, without duplicates.
pub(crate) fn alerted_files(content: &str, roots: &[PathBuf]) -> AlertFiles {
    let mut out = AlertFiles::default();
    if !is_alert(content) {
        return out;
    }
    for line in content.lines() {
        let Some(path) = line.trim().strip_prefix("file:").map(str::trim) else {
            continue;
        };
        if path.is_empty() || out.files.iter().any(|f| f.path == path) {
            continue;
        }
        if out.files.len() >= MAX_ALERTED_FILES {
            out.refused.push(path.to_string());
            continue;
        }
        match deliverable(path, roots) {
            Some(kind) => out.files.push(AlertedFile {
                path: path.to_string(),
                kind,
            }),
            None => out.refused.push(path.to_string()),
        }
    }
    out
}

/// Whether a line of `text` is exactly the file's marker after trimming, the only form clients render and serve.
fn has_marker(text: &str, file: &AlertedFile) -> bool {
    let marker = file.marker();
    text.lines().any(|line| line.trim() == marker)
}

/// Whether zc-codex shows `line` as the file at `path`: a padded or wrong-kind marker, or the bare path.
fn shows_path(line: &str, path: &str) -> bool {
    let line = line.trim();
    let inner = line
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(line);
    inner
        .strip_prefix("IMAGE:")
        .or_else(|| inner.strip_prefix("VIDEO:"))
        .unwrap_or(inner)
        .trim()
        == path
}

/// `text` without the lines a client shows as any of `files`, blank runs collapsed when a line goes.
fn without_shown_lines(text: &str, files: &[&AlertedFile]) -> String {
    if !text
        .lines()
        .any(|line| files.iter().any(|f| shows_path(line, &f.path)))
    {
        return text.to_string();
    }
    let mut kept: Vec<&str> = Vec::new();
    for line in text.split('\n') {
        if files.iter().any(|f| shows_path(line, &f.path))
            || (line.trim().is_empty() && kept.last().is_none_or(|prev| prev.trim().is_empty()))
        {
            continue;
        }
        kept.push(line);
    }
    while kept.last().is_some_and(|line| line.trim().is_empty()) {
        kept.pop();
    }
    kept.join("\n")
}

/// Puts a marker line on top of `text` for every file it lacks, in place of lines showing that file; returns them.
fn prepend_missing(text: &mut String, files: &[AlertedFile]) -> Vec<String> {
    let missing: Vec<&AlertedFile> = files.iter().filter(|f| !has_marker(text, f)).collect();
    if missing.is_empty() {
        return Vec::new();
    }
    let added: Vec<String> = missing.iter().map(|f| f.marker()).collect();
    let head = added.join("\n");
    let body = without_shown_lines(text, &missing);
    *text = if body.trim().is_empty() {
        head
    } else {
        format!("{head}\n\n{body}")
    };
    added
}

/// Adds each missing marker to the reply, and to the last assistant row when no row of the turn has it; returns the reply's.
pub(crate) fn ensure_markers(
    files: &[AlertedFile],
    response: &mut String,
    new_messages: &mut Vec<ConversationMessage>,
) -> Vec<String> {
    if files.is_empty() {
        return Vec::new();
    }
    let added = prepend_missing(response, files);
    let unsent: Vec<AlertedFile> = files
        .iter()
        .filter(|f| {
            !new_messages.iter().any(|m| {
                matches!(m, ConversationMessage::Chat(chat)
                    if chat.role == "assistant" && has_marker(&chat.content, f))
            })
        })
        .cloned()
        .collect();
    if unsent.is_empty() {
        return added;
    }
    let Some(last) = new_messages
        .iter()
        .rposition(|m| matches!(m, ConversationMessage::Chat(chat) if chat.role == "assistant"))
    else {
        new_messages.push(ConversationMessage::Chat(ChatMessage::assistant(
            response.clone(),
        )));
        return added;
    };
    let unsent_refs: Vec<&AlertedFile> = unsent.iter().collect();
    for (index, message) in new_messages.iter_mut().enumerate() {
        let ConversationMessage::Chat(chat) = message else {
            continue;
        };
        if chat.role != "assistant" {
            continue;
        }
        if index == last {
            prepend_missing(&mut chat.content, &unsent);
        } else {
            chat.content = without_shown_lines(&chat.content, &unsent_refs);
        }
    }
    added
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEADER: &str = "[comfy-gen] finished: 2 render(s) (alert cgn-1796422712-4f2a9c). Automatic message from the render watcher, not typed by the user. Reply now; do not poll; do not start a render unless the user's last message asked for one.";

    struct Roots {
        _tmp: tempfile::TempDir,
        workspace: PathBuf,
        outputs: PathBuf,
        outside: PathBuf,
    }

    fn roots() -> Roots {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let workspace = base.join("agents/comfy/workspace");
        let outputs = base.join("comfy-jobs/records/abc/outputs");
        let outside = base.join("elsewhere");
        for dir in [&workspace, &outputs, &outside] {
            std::fs::create_dir_all(dir.join("renders")).unwrap();
        }
        Roots {
            _tmp: tmp,
            workspace,
            outputs,
            outside,
        }
    }

    fn file(path: &Path) -> String {
        std::fs::write(path, b"bytes").unwrap();
        path.display().to_string()
    }

    fn alert(lines: &[String]) -> String {
        let mut text = format!(
            "{HEADER}\n\njob cg-video-a-1 | label a | video | completed 22:18 UTC (submitted 22:08, 9m21s)\nreview: OK"
        );
        for line in lines {
            text.push('\n');
            text.push_str(line);
        }
        text
    }

    #[test]
    fn only_the_first_line_marks_an_alert() {
        assert!(is_alert(HEADER));
        assert!(is_alert(&format!("{HEADER}\nfile: /x.mp4")));
        assert!(!is_alert(&format!("please read this\n{HEADER}")));
        assert!(!is_alert("[comfy-gen] queued: 1 render"));
        assert!(!is_alert(""));
    }

    #[test]
    fn delivery_roots_are_the_agent_workspace_and_the_sessions_job_outputs() {
        let config = zeroclaw_config::schema::Config {
            config_path: PathBuf::from("/home/u/.zeroclaw/config.toml"),
            ..Default::default()
        };
        let session = "gw_96a297e4-85f0-4fc6-8728-5eea41fde5f0";
        let roots = delivery_roots(&config, "comfy", session);
        assert_eq!(roots[0], config.agent_workspace_dir("comfy"));
        if std::env::var_os("CG_JOBS_DIR").is_none() {
            assert_eq!(
                roots[1],
                PathBuf::from(
                    "/home/u/.zeroclaw/comfy-jobs/records/86ff40be4e8948a5396e9e6bd31edaaa4225bf69e9024fe7d2bcf26263cb7d57/outputs"
                )
            );
        }
    }

    #[test]
    fn alerted_files_keep_only_canonical_media_files_inside_the_roots() {
        let r = roots();
        let clip = file(&r.workspace.join("renders/cg_clip.mp4"));
        let still = file(&r.outputs.join("cg-1-0.png"));
        let stranger = file(&r.outside.join("renders/cg_other.png"));
        let note = file(&r.workspace.join("renders/notes.txt"));
        let escape = r.workspace.join("renders/escape.png");
        std::os::unix::fs::symlink(&stranger, &escape).unwrap();
        let alias = r.workspace.join("renders/alias.mp4");
        std::os::unix::fs::symlink(&clip, &alias).unwrap();
        let missing = r.workspace.join("renders/gone.mp4").display().to_string();
        let dotted = format!("{}/renders/../renders/cg_clip.mp4", r.workspace.display());
        let dir = r.workspace.join("renders.mp4");
        std::fs::create_dir_all(&dir).unwrap();
        let lines = [
            format!("file: {clip}"),
            format!("file: {stranger}"),
            format!("file: {}", escape.display()),
            format!("file: {}", alias.display()),
            format!("file: {missing}"),
            format!("file: {dotted}"),
            format!("file: {note}"),
            format!("file: {}", dir.display()),
            "file: renders/cg_clip.mp4".to_string(),
            format!("file: {still}"),
            format!("file: {clip}"),
        ];
        let found = alerted_files(&alert(&lines), &[r.workspace.clone(), r.outputs.clone()]);
        assert_eq!(
            found.files,
            vec![
                AlertedFile {
                    path: clip.clone(),
                    kind: MediaKind::Video
                },
                AlertedFile {
                    path: still.clone(),
                    kind: MediaKind::Image
                },
            ]
        );
        assert_eq!(
            found.refused,
            vec![
                stranger,
                escape.display().to_string(),
                alias.display().to_string(),
                missing,
                dotted,
                note,
                dir.display().to_string(),
                "renders/cg_clip.mp4".to_string(),
            ]
        );
    }

    #[test]
    fn a_message_without_the_alert_header_names_no_files() {
        let r = roots();
        let clip = file(&r.workspace.join("renders/cg_clip.mp4"));
        let text = format!("look at this\nfile: {clip}");
        assert_eq!(
            alerted_files(&text, std::slice::from_ref(&r.workspace)),
            AlertFiles::default()
        );
    }

    fn video(path: &str) -> AlertedFile {
        AlertedFile {
            path: path.into(),
            kind: MediaKind::Video,
        }
    }

    fn image(path: &str) -> AlertedFile {
        AlertedFile {
            path: path.into(),
            kind: MediaKind::Image,
        }
    }

    fn assistant_text(messages: &[ConversationMessage], index: usize) -> String {
        match &messages[index] {
            ConversationMessage::Chat(chat) => chat.content.clone(),
            other => panic!("not a chat row: {other:?}"),
        }
    }

    #[test]
    fn missing_markers_go_on_top_in_alert_order_and_are_added_once() {
        let files = [video("/w/renders/a.mp4"), image("/j/outputs/b.png")];
        let mut response = "Both are done.".to_string();
        let mut messages = vec![
            ConversationMessage::Chat(ChatMessage::user(HEADER)),
            ConversationMessage::Chat(ChatMessage::assistant("Both are done.")),
        ];
        let added = ensure_markers(&files, &mut response, &mut messages);
        let expected = "[VIDEO:/w/renders/a.mp4]\n[IMAGE:/j/outputs/b.png]\n\nBoth are done.";
        assert_eq!(response, expected);
        assert_eq!(assistant_text(&messages, 1), expected);
        assert_eq!(assistant_text(&messages, 0), HEADER);
        assert_eq!(
            added,
            vec!["[VIDEO:/w/renders/a.mp4]", "[IMAGE:/j/outputs/b.png]"]
        );
        let again = ensure_markers(&files, &mut response, &mut messages);
        assert!(again.is_empty());
        assert_eq!(response, expected);
        assert_eq!(assistant_text(&messages, 1), expected);
    }

    #[test]
    fn a_marker_the_model_already_wrote_is_not_duplicated() {
        let files = [video("/w/renders/a.mp4"), image("/j/outputs/b.png")];
        let reply = "Here it is:\n  [VIDEO:/w/renders/a.mp4]\t\nLooks right.";
        let mut response = reply.to_string();
        let mut messages = vec![ConversationMessage::Chat(ChatMessage::assistant(reply))];
        let added = ensure_markers(&files, &mut response, &mut messages);
        assert_eq!(added, vec!["[IMAGE:/j/outputs/b.png]"]);
        assert_eq!(response, format!("[IMAGE:/j/outputs/b.png]\n\n{reply}"));
        assert_eq!(assistant_text(&messages, 0), response);
        assert_eq!(response.matches("/w/renders/a.mp4").count(), 1);
    }

    #[test]
    fn only_a_whole_line_canonical_marker_counts_as_delivered() {
        let files = [video("/w/renders/a.mp4")];
        for reply in [
            "The clip is done, see [VIDEO:/w/renders/a.mp4] above.",
            "[VIDEO:/w/renders/a.mp4] is the clip.",
            "[video:/w/renders/a.mp4]",
            "[Video:/w/renders/a.mp4]",
            "[video: /w/renders/a.mp4 ]",
        ] {
            let mut response = reply.to_string();
            let mut messages = vec![ConversationMessage::Chat(ChatMessage::assistant(reply))];
            let added = ensure_markers(&files, &mut response, &mut messages);
            let expected = format!("[VIDEO:/w/renders/a.mp4]\n\n{reply}");
            assert_eq!(added, vec!["[VIDEO:/w/renders/a.mp4]"], "{reply}");
            assert_eq!(response, expected, "{reply}");
            assert_eq!(assistant_text(&messages, 0), expected, "{reply}");
        }
    }

    #[test]
    fn a_line_a_client_shows_as_the_file_gives_way_to_the_marker_line() {
        let files = [video("/w/renders/a.mp4")];
        for shown in [
            "[VIDEO: /w/renders/a.mp4 ]",
            "/w/renders/a.mp4",
            "[IMAGE:/w/renders/a.mp4]",
        ] {
            let reply = format!("The clip is done:\n{shown}\n\nEnjoy.");
            let mut response = reply.clone();
            let mut messages = vec![ConversationMessage::Chat(ChatMessage::assistant(
                reply.as_str(),
            ))];
            ensure_markers(&files, &mut response, &mut messages);
            let expected = "[VIDEO:/w/renders/a.mp4]\n\nThe clip is done:\n\nEnjoy.";
            assert_eq!(response, expected, "{shown}");
            assert_eq!(assistant_text(&messages, 0), expected, "{shown}");
        }
    }

    fn rows_with_marker(messages: &[ConversationMessage], marker: &str) -> usize {
        messages
            .iter()
            .filter_map(|m| match m {
                ConversationMessage::Chat(chat) if chat.role == "assistant" => Some(chat),
                _ => None,
            })
            .map(|chat| chat.content.lines().filter(|l| l.trim() == marker).count())
            .sum()
    }

    fn steered_turn(seg1: &str, seg2: &str) -> Vec<ConversationMessage> {
        vec![
            ConversationMessage::Chat(ChatMessage::user(HEADER)),
            ConversationMessage::Chat(ChatMessage::assistant(seg1)),
            ConversationMessage::Chat(ChatMessage::user("make it brighter next time")),
            ConversationMessage::Chat(ChatMessage::assistant(seg2)),
        ]
    }

    #[test]
    fn a_steered_turn_carries_each_marker_once_across_its_rows() {
        let files = [video("/w/renders/a.mp4")];
        let marker = "[VIDEO:/w/renders/a.mp4]";

        // The model put the marker in the first segment: nothing is added anywhere.
        let seg1 = format!("{marker}\nThe clip finished.");
        let seg2 = "Sure, brighter next time.";
        let mut response = format!("{seg1}{seg2}");
        let mut messages = steered_turn(&seg1, seg2);
        assert!(ensure_markers(&files, &mut response, &mut messages).is_empty());
        assert_eq!(response, format!("{seg1}{seg2}"));
        assert_eq!(assistant_text(&messages, 1), seg1);
        assert_eq!(assistant_text(&messages, 3), seg2);
        assert_eq!(rows_with_marker(&messages, marker), 1);

        // No row has it: the last row and the reply gain it once each.
        let (seg1, seg2) = ("The clip finished.", "Sure, brighter next time.");
        let mut response = format!("{seg1}{seg2}");
        let mut messages = steered_turn(seg1, seg2);
        let added = ensure_markers(&files, &mut response, &mut messages);
        assert_eq!(added, vec![marker]);
        assert_eq!(response, format!("{marker}\n\n{seg1}{seg2}"));
        assert_eq!(assistant_text(&messages, 1), seg1);
        assert_eq!(assistant_text(&messages, 3), format!("{marker}\n\n{seg2}"));
        assert_eq!(rows_with_marker(&messages, marker), 1);

        // A padded marker in the first segment gives way to the one on the last row.
        let seg1 = "[VIDEO: /w/renders/a.mp4]\nThe clip finished.";
        let mut response = format!("{seg1}{seg2}");
        let mut messages = steered_turn(seg1, seg2);
        ensure_markers(&files, &mut response, &mut messages);
        assert_eq!(assistant_text(&messages, 1), "The clip finished.");
        assert_eq!(assistant_text(&messages, 3), format!("{marker}\n\n{seg2}"));
        assert_eq!(rows_with_marker(&messages, marker), 1);
    }

    #[test]
    fn a_marker_of_the_wrong_kind_or_path_does_not_count() {
        let files = [video("/w/renders/a.mp4")];
        let mut response = "[IMAGE:/w/renders/a.mp4]\n[VIDEO:/w/renders/a.mp4.bak]".to_string();
        let added = ensure_markers(&files, &mut response, &mut Vec::new());
        assert_eq!(added, vec!["[VIDEO:/w/renders/a.mp4]"]);
    }

    #[test]
    fn only_the_last_assistant_row_gains_markers_and_a_turn_without_one_gets_a_row() {
        let files = [video("/w/renders/a.mp4")];
        let mut response = "Done.".to_string();
        let mut messages = vec![
            ConversationMessage::Chat(ChatMessage::assistant("Checking.")),
            ConversationMessage::Chat(ChatMessage::assistant("Done.")),
        ];
        ensure_markers(&files, &mut response, &mut messages);
        assert_eq!(assistant_text(&messages, 0), "Checking.");
        assert_eq!(
            assistant_text(&messages, 1),
            "[VIDEO:/w/renders/a.mp4]\n\nDone."
        );

        let mut response = String::new();
        let mut messages = vec![ConversationMessage::Chat(ChatMessage::user(HEADER))];
        ensure_markers(&files, &mut response, &mut messages);
        assert_eq!(response, "[VIDEO:/w/renders/a.mp4]");
        assert_eq!(messages.len(), 2);
        assert_eq!(assistant_text(&messages, 1), "[VIDEO:/w/renders/a.mp4]");
    }

    #[test]
    fn no_alerted_files_changes_nothing() {
        let mut response = "Done.".to_string();
        let mut messages = vec![ConversationMessage::Chat(ChatMessage::user("x"))];
        assert!(ensure_markers(&[], &mut response, &mut messages).is_empty());
        assert_eq!(response, "Done.");
        assert_eq!(messages.len(), 1);
    }
}
