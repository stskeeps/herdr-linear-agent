//! Reviews of other people's pull requests: when an issue of a team with
//! `review_videos` newly enters the team's review state without being
//! delegated to the app user, each open pull request attached to it gets
//! `reviews.command`, started detached. The command reviews the pull request
//! and posts the result itself; the ticker only starts it, at most
//! `reviews.max_running` at a time, and logs how it ended.
//!
//! What was seen and started is kept in `reviews.json` in the state folder.
//! The first read only records what is already in review, so turning the
//! setting on does not review the backlog.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use super::reconcile::{Deps, Reconciler};
use crate::config::Config;
use crate::herdr::Herdr;
use crate::linear::task::Levels;

const STORE: &str = "reviews.json";
/// Branches of this plugin's own workers; their runs post their own review.
const OWN_BRANCH_PREFIX: &str = "herdr-linear-agent/";
const GH_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Default, Serialize, Deserialize)]
struct Store {
    /// Workspaces whose first read was recorded without starting anything.
    #[serde(default)]
    baselined: BTreeSet<String>,
    /// Per workspace, the identifiers of the issues in review at the last
    /// read: an issue missing from it has newly entered the state.
    #[serde(default)]
    in_review: BTreeMap<String, BTreeSet<String>>,
    /// Per pull request URL.
    #[serde(default)]
    pulls: BTreeMap<String, Pull>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Pull {
    issue: String,
    /// The head commit last seen; empty for a baseline entry.
    head: String,
    status: Status,
    #[serde(default)]
    pid: Option<u32>,
    #[serde(default)]
    started_at: Option<String>,
    #[serde(default)]
    work: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    /// In review when the setting was turned on; never reviewed.
    Baseline,
    /// Closed, merged, or one of this plugin's own branches.
    Skipped,
    Queued,
    Running,
    Posted,
    Failed,
}

/// A pull request URL's owner, repository and number.
fn pull_parts(url: &str) -> Option<(String, String, u64)> {
    let rest = url.strip_prefix("https://github.com/")?;
    let mut parts = rest.split('/');
    let owner = parts.next()?;
    let repo = parts.next()?;
    if parts.next()? != "pull" {
        return None;
    }
    let number = parts.next()?.split(['#', '?']).next()?.parse().ok()?;
    if owner.is_empty() || repo.is_empty() {
        return None;
    }
    Some((owner.into(), repo.into(), number))
}

/// The canonical form of a pull request URL, without fragment or sub-page.
fn canonical(url: &str) -> Option<String> {
    let (owner, repo, number) = pull_parts(url)?;
    Some(format!("https://github.com/{owner}/{repo}/pull/{number}"))
}

fn load(path: &Path) -> Store {
    std::fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn save(path: &Path, store: &Store) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(store)?)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Whether the process is alive and still the review command.
fn alive(pid: u32, command: &Path) -> bool {
    let Ok(cmdline) = std::fs::read(format!("/proc/{pid}/cmdline")) else {
        return false;
    };
    let name = command
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    String::from_utf8_lossy(&cmdline).contains(&name)
}

/// What `gh` says about an open-or-not pull request: its state, head commit
/// and head branch.
async fn pull_info(url: &str) -> Result<(String, String, String)> {
    let output = tokio::time::timeout(
        GH_TIMEOUT,
        tokio::process::Command::new("gh")
            .args(["pr", "view", url, "--json", "state,headRefOid,headRefName"])
            .stdin(std::process::Stdio::null())
            .output(),
    )
    .await
    .map_err(|_| anyhow!("gh pr view timed out"))?
    .context("could not run gh")?;
    if !output.status.success() {
        bail!(
            "gh pr view failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    let info: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    let field = |name: &str| info[name].as_str().unwrap_or_default().to_string();
    Ok((field("state"), field("headRefOid"), field("headRefName")))
}

fn work_root(config: &Config, state_dir: &Path) -> PathBuf {
    config
        .reviews
        .work_dir
        .clone()
        .unwrap_or_else(|| state_dir.join("reviews"))
}

/// Starts the review command detached and returns its pid.
async fn start(command: &Path, url: &str, work: &Path) -> Result<u32> {
    std::fs::create_dir_all(work)?;
    let output = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(r#"setsid nohup "$0" "$1" "$2" >"$3" 2>&1 </dev/null & echo $!"#)
        .arg(command)
        .arg(url)
        .arg(work.join("video.mp4"))
        .arg(work.join("run.log"))
        .env("PR_VIDEO_WORK", work)
        .stdin(std::process::Stdio::null())
        .output()
        .await
        .context("could not start the review command")?;
    let pid = String::from_utf8_lossy(&output.stdout).trim().parse()?;
    Ok(pid)
}

/// Whether a finished review's log shows the posted comment's URL.
fn posted(work: &Path) -> bool {
    std::fs::read_to_string(work.join("run.log"))
        .map(|log| {
            log.lines()
                .rev()
                .take(20)
                .any(|line| line.contains("github.com/") && line.contains("#issuecomment-"))
        })
        .unwrap_or(false)
}

impl Reconciler {
    /// Takes a new review-state read into the store and starts the queued
    /// reviews that fit under the limit.
    pub(super) async fn reviews<H: Herdr>(&mut self, d: &Deps<'_, H>, levels: &Levels) {
        if !d
            .config
            .workspaces
            .values()
            .any(|w| w.teams.values().any(|t| t.review_videos))
        {
            return;
        }
        let state_dir = d.ctx.state_dir();
        let path = state_dir.join(STORE);
        let mut store = load(&path);
        let mut changed = false;

        for (workspace, level) in levels {
            let Some(read) = &level.in_review else {
                continue;
            };
            if self.review_read.get(workspace) == Some(&read.read_at) {
                continue;
            }
            self.review_read.insert(workspace.clone(), read.read_at);
            changed = true;
            let app_user = level.app_user.clone();
            let baseline = !store.baselined.contains(workspace);
            let before = store.in_review.remove(workspace).unwrap_or_default();
            let mut now_in = BTreeSet::new();
            for issue in &read.issues {
                now_in.insert(issue.identifier.clone());
                // Delegated to this agent: its own run posts the review.
                if issue.delegate.is_some() && issue.delegate == app_user {
                    continue;
                }
                let entered = !before.contains(&issue.identifier);
                for url in issue.urls.iter().filter_map(|u| canonical(u)) {
                    if baseline {
                        store.pulls.entry(url).or_insert(Pull {
                            issue: issue.identifier.clone(),
                            head: String::new(),
                            status: Status::Baseline,
                            pid: None,
                            started_at: None,
                            work: None,
                        });
                        continue;
                    }
                    let known = store.pulls.get(&url);
                    // A pull request is looked at when it is new, or when its
                    // issue re-entered the review state.
                    if known.is_some() && !entered {
                        continue;
                    }
                    if known.is_some_and(|p| matches!(p.status, Status::Queued | Status::Running)) {
                        continue;
                    }
                    let (state, head, branch) = match pull_info(&url).await {
                        Ok(info) => info,
                        Err(error) => {
                            d.log
                                .line(&format!("{}: review of {url}: {error:#}", issue.identifier));
                            continue;
                        }
                    };
                    if known.is_some_and(|p| p.head == head) {
                        continue;
                    }
                    let status = if state != "OPEN" || branch.starts_with(OWN_BRANCH_PREFIX) {
                        Status::Skipped
                    } else {
                        d.log
                            .line(&format!("{}: review of {url} queued", issue.identifier));
                        Status::Queued
                    };
                    store.pulls.insert(
                        url,
                        Pull {
                            issue: issue.identifier.clone(),
                            head,
                            status,
                            pid: None,
                            started_at: None,
                            work: None,
                        },
                    );
                }
            }
            if baseline {
                store.baselined.insert(workspace.clone());
                d.log.line(&format!(
                    "{workspace}: reviews: {} issue(s) already in review recorded, not reviewed",
                    now_in.len()
                ));
            }
            store.in_review.insert(workspace.clone(), now_in);
        }

        let command = d.config.reviews.command.clone();
        let mut running = 0;
        for (url, pull) in store.pulls.iter_mut() {
            if pull.status != Status::Running {
                continue;
            }
            if pull.pid.is_some_and(|pid| alive(pid, &command)) {
                running += 1;
                continue;
            }
            let work = pull.work.clone().unwrap_or_default();
            pull.status = if posted(&work) {
                Status::Posted
            } else {
                Status::Failed
            };
            pull.pid = None;
            changed = true;
            let outcome = if pull.status == Status::Posted {
                "posted".to_string()
            } else {
                format!(
                    "ended without posting; see {}",
                    work.join("run.log").display()
                )
            };
            d.log
                .line(&format!("{}: review of {url} {outcome}", pull.issue));
        }

        let root = work_root(d.config, &state_dir);
        let max = d.config.reviews.max_running as usize;
        for (url, pull) in store.pulls.iter_mut() {
            if running >= max {
                break;
            }
            if pull.status != Status::Queued {
                continue;
            }
            let Some((_, repo, number)) = pull_parts(url) else {
                pull.status = Status::Skipped;
                continue;
            };
            let work = root.join(format!("{repo}-{number}"));
            changed = true;
            match start(&command, url, &work).await {
                Ok(pid) => {
                    running += 1;
                    pull.status = Status::Running;
                    pull.pid = Some(pid);
                    pull.started_at = Some(Timestamp::now().to_string());
                    pull.work = Some(work.clone());
                    d.log.line(&format!(
                        "{}: review of {url} started (log: {})",
                        pull.issue,
                        work.join("run.log").display()
                    ));
                }
                Err(error) => {
                    pull.status = Status::Failed;
                    d.log.line(&format!(
                        "{}: review of {url} did not start: {error:#}",
                        pull.issue
                    ));
                }
            }
        }

        if changed && let Err(error) = save(&path, &store) {
            d.log.line(&format!(
                "reviews: could not save {}: {error:#}",
                path.display()
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pull_urls_are_recognized_and_canonical() {
        assert_eq!(
            canonical("https://github.com/venhoai/venho-desktop/pull/64"),
            Some("https://github.com/venhoai/venho-desktop/pull/64".into())
        );
        assert_eq!(
            canonical("https://github.com/venhoai/venho-desktop/pull/64/files#diff-1"),
            Some("https://github.com/venhoai/venho-desktop/pull/64".into())
        );
        assert_eq!(
            canonical("https://github.com/venhoai/venho-desktop/pull/64#issuecomment-1"),
            Some("https://github.com/venhoai/venho-desktop/pull/64".into())
        );
        assert_eq!(
            canonical("https://github.com/venhoai/venho-desktop/issues/3"),
            None
        );
        assert_eq!(canonical("https://linear.app/x/issue/VEN-1"), None);
        assert_eq!(
            canonical("https://github.com/venhoai/venho-desktop/pull/x"),
            None
        );
    }

    #[test]
    fn a_finished_review_counts_as_posted_only_with_a_comment_url() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("run.log"), "rendering 100%\nvideo: x.mp4\n").unwrap();
        assert!(!posted(dir.path()));
        std::fs::write(
            dir.path().join("run.log"),
            "video: x.mp4\nhttps://github.com/o/r/pull/1#issuecomment-123\n",
        )
        .unwrap();
        assert!(posted(dir.path()));
    }

    #[test]
    fn the_store_survives_a_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(STORE);
        let mut store = Store::default();
        store.baselined.insert("main".into());
        store.pulls.insert(
            "https://github.com/o/r/pull/1".into(),
            Pull {
                issue: "VEN-1".into(),
                head: "abc".into(),
                status: Status::Queued,
                pid: None,
                started_at: None,
                work: None,
            },
        );
        save(&path, &store).unwrap();
        let back = load(&path);
        assert!(back.baselined.contains("main"));
        assert_eq!(
            back.pulls["https://github.com/o/r/pull/1"].status,
            Status::Queued
        );
    }
}
