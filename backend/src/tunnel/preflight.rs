//! Bounded sing-box validation. Persistent state contains only node identities,
//! digests and retry metadata. The reconcile lock serializes these transitions.
use super::{
    Command, Duration, HashSet, Instant, Path, PathBuf, RemoveOnDrop, Retry, Value, build_config,
    write_config,
};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

pub(super) type Node = (i64, Value, i64);
type Key = (i64, i64, [u8; 32]);
pub(super) type Group = Vec<Key>;

pub(super) fn fingerprint(nodes: &[Node]) -> Group {
    nodes
        .iter()
        .map(|(id, spec, port)| {
            (
                *id,
                *port,
                Sha256::digest(spec.to_string().as_bytes()).into(),
            )
        })
        .collect()
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct BinaryId {
    path: PathBuf,
    len: u64,
    modified: std::time::SystemTime,
}

impl BinaryId {
    pub(super) fn read(binary: &Path) -> std::io::Result<Self> {
        let path = binary.canonicalize()?;
        let metadata = path.metadata()?;
        Ok(Self {
            path,
            len: metadata.len(),
            modified: metadata.modified()?,
        })
    }
}

pub(super) const PENDING: &str = "sing-box check in progress";
pub(super) const START_FAILED: &str = "sing-box start failed; retry scheduled";
const UNAVAILABLE: &str = "sing-box checker unavailable; retry scheduled";
const CONFLICT: &str = "sing-box group rejected; retry scheduled";
const ALL_BAD: &str = "all sing-box nodes rejected; retry scheduled";

#[derive(Default)]
struct GroupRetry {
    key: Group,
    retry: Retry,
    reason: &'static str,
}

impl GroupRetry {
    fn fail(&mut self, group: &Group, reason: &'static str) -> &'static str {
        if self.key != *group {
            self.key.clone_from(group);
            self.retry = Retry::default();
        }
        self.reason = reason;
        self.retry.fail(Instant::now());
        reason
    }

    fn cooling(&self, group: &Group) -> bool {
        self.key == *group && self.retry.cooling(Instant::now())
    }
}

struct Scan {
    snapshot: Group,
    eligible: HashSet<i64>,
    next: usize,
    rejected: HashSet<Key>,
}

#[derive(Default)]
pub(super) struct Preflight {
    binary: Option<BinaryId>,
    supported: bool,
    accepted: Group,
    scan: Option<Scan>,
    rejected: HashMap<Key, Retry>,
    group: GroupRetry,
    launch: HashMap<Group, Retry>,
    // Only a hint for selecting a subset. Always use the current snapshot's
    // ports and revalidate the subset against the current binary.
    healthy: HashMap<i64, [u8; 32]>,
    pub(super) recovering: bool,
}

impl Preflight {
    pub(super) fn use_binary(&mut self, binary: &BinaryId) -> bool {
        if self.binary.as_ref() == Some(binary) {
            return false;
        }
        *self = Self {
            binary: Some(binary.clone()),
            healthy: std::mem::take(&mut self.healthy),
            ..Self::default()
        };
        true
    }

    pub(super) fn launch_failed(&mut self, group: &Group) {
        self.launch
            .entry(group.clone())
            .or_default()
            .fail(Instant::now());
    }

    pub(super) fn launch_cooling(&self, group: &Group) -> bool {
        self.launch
            .get(group)
            .is_some_and(|retry| retry.cooling(Instant::now()))
    }

    pub(super) fn launched(&mut self, group: &Group, ready: &crate::proxy::ReadyInlets) {
        if ready.is_empty() {
            return;
        }
        self.launch.remove(group);
        self.healthy = group
            .iter()
            .filter(|(id, port, _)| ready.contains(&(*id, *port)))
            .map(|(id, _, digest)| (*id, *digest))
            .collect();
    }

    pub(super) fn isolated(&self) -> usize {
        self.rejected.len()
    }

    pub(super) fn permits(&self, running: &Group) -> bool {
        running.iter().all(|key| {
            !self.rejected.contains_key(key)
                && self
                    .scan
                    .as_ref()
                    .is_none_or(|scan| !scan.rejected.contains(key))
        })
    }

    // Freeze eligibility during a multi-tick scan. An expiring cooldown must
    // not repeatedly reset the cursor before the last node gets checked.
    pub(super) async fn screen(
        &mut self,
        nodes: &mut Vec<Node>,
        checker: &mut Checker<'_>,
    ) -> Result<Group, &'static str> {
        let snapshot = fingerprint(nodes);
        let live: HashMap<_, _> = snapshot.iter().map(|key| (key.0, *key)).collect();
        let current = |key: &Key| live.get(&key.0) == Some(key);
        self.rejected.retain(|key, _| current(key));
        self.healthy
            .retain(|id, digest| live.get(id).is_some_and(|key| key.2 == *digest));
        if !self.accepted.iter().all(current) {
            self.accepted.clear();
        }
        if !self.group.key.iter().all(current) {
            self.group = GroupRetry::default();
        }
        if self
            .scan
            .as_ref()
            .is_some_and(|scan| scan.snapshot != snapshot)
        {
            self.scan = None;
        }
        let now = Instant::now();
        let eligible = |key: &Key| match &self.scan {
            Some(scan) => scan.eligible.contains(&key.0),
            None => !self
                .rejected
                .get(key)
                .is_some_and(|retry| retry.cooling(now)),
        };
        let mut group: Group = snapshot.iter().copied().filter(eligible).collect();
        self.recovering = self.launch_cooling(&group);
        if !self.launch.is_empty() {
            let subset: Group = group
                .iter()
                .copied()
                .filter(|key| self.healthy.contains_key(&key.0) && !self.rejected.contains_key(key))
                .collect();
            // Both deadlines can expire between polls. Retrying the full group
            // must preserve the current recovery subset's failure count too.
            self.launch.retain(|failed, retry| {
                failed == &group
                    || failed == &subset
                    || (retry.cooling(now) && failed.iter().all(current))
            });
            if self.recovering {
                if subset.is_empty() || self.launch_cooling(&subset) {
                    return Err(START_FAILED);
                }
                group = subset;
            }
        }
        if group.is_empty() {
            return Err(ALL_BAD);
        }
        let eligible_ids: HashSet<_> = group.iter().map(|key| key.0).collect();
        nodes.retain(|node| eligible_ids.contains(&node.0));
        if group == self.accepted {
            return Ok(group);
        }
        if self.group.cooling(&group) {
            return Err(self.group.reason);
        }
        if !self.supported {
            // Unsupported commands, signals and timeouts cannot indict a node.
            if checker.check(&[]).await? != Outcome::Accepted {
                return Err(self.group.fail(&group, UNAVAILABLE));
            }
            self.supported = true;
        }
        if self.scan.is_none() {
            match checker.check(nodes).await? {
                Outcome::Accepted => return Ok(self.accept(group)),
                Outcome::Unavailable => return Err(self.group.fail(&group, UNAVAILABLE)),
                Outcome::Rejected if nodes.len() == 1 => {
                    self.rejected
                        .entry(group[0])
                        .or_default()
                        .fail(Instant::now());
                    return Err(ALL_BAD);
                }
                Outcome::Rejected => {
                    self.scan = Some(Scan {
                        snapshot,
                        eligible: eligible_ids,
                        next: 0,
                        rejected: HashSet::new(),
                    });
                }
            }
        }
        let scan = self.scan.as_mut().unwrap();
        while scan.next < nodes.len() {
            let index = scan.next;
            match checker.check(std::slice::from_ref(&nodes[index])).await? {
                Outcome::Accepted => {}
                Outcome::Rejected => {
                    scan.rejected.insert(group[index]);
                }
                Outcome::Unavailable => return Err(self.group.fail(&group, UNAVAILABLE)),
            }
            scan.next += 1;
        }
        let scan = self.scan.take().unwrap();
        if scan.rejected.is_empty() {
            return Err(self.group.fail(&group, CONFLICT));
        }
        let now = Instant::now();
        let mut retained = scan.eligible;
        for key in scan.rejected {
            self.rejected.entry(key).or_default().fail(now);
            retained.remove(&key.0);
        }
        nodes.retain(|node| retained.contains(&node.0));
        group.retain(|key| retained.contains(&key.0));
        self.accepted.clear();
        if group.is_empty() {
            return Err(ALL_BAD);
        }
        self.verify_final(nodes, group, checker).await
    }

    // Also used when reserving the actual inlets changed the checked config.
    pub(super) async fn verify_final(
        &mut self,
        nodes: &[Node],
        group: Group,
        checker: &mut Checker<'_>,
    ) -> Result<Group, &'static str> {
        match checker.check(nodes).await? {
            Outcome::Accepted => Ok(self.accept(group)),
            Outcome::Rejected => Err(self.group.fail(&group, CONFLICT)),
            Outcome::Unavailable => Err(self.group.fail(&group, UNAVAILABLE)),
        }
    }

    fn accept(&mut self, group: Group) -> Group {
        self.group = GroupRetry::default();
        for key in &group {
            self.rejected.remove(key);
        }
        self.accepted.clone_from(&group);
        group
    }
}

#[derive(PartialEq, Eq)]
enum Outcome {
    Accepted,
    Rejected,
    Unavailable,
}

const TIMEOUT: Duration = Duration::from_secs(2);

pub(super) struct Checker<'a> {
    binary: &'a Path,
    directory: &'a Path,
    cleanup: Arc<Mutex<()>>,
    remaining: u8,
    deadline: Instant,
    #[cfg(test)]
    fake: Option<fn(&[Node]) -> Outcome>,
}

impl<'a> Checker<'a> {
    pub(super) fn new(binary: &'a Path, directory: &'a Path, cleanup: Arc<Mutex<()>>) -> Self {
        Self {
            binary,
            directory,
            cleanup,
            remaining: 8,
            deadline: Instant::now() + Duration::from_secs(8),
            #[cfg(test)]
            fake: None,
        }
    }

    pub(super) fn has_budget(&self) -> bool {
        self.remaining > 0 && Instant::now() + TIMEOUT <= self.deadline
    }

    async fn check(&mut self, nodes: &[Node]) -> Result<Outcome, &'static str> {
        if !self.has_budget() {
            return Err(PENDING);
        }
        self.remaining -= 1;
        #[cfg(test)]
        if let Some(fake) = self.fake {
            return Ok(if nodes.is_empty() {
                Outcome::Accepted
            } else {
                fake(nodes)
            });
        }
        let deadline = Instant::now() + TIMEOUT;
        // Register before spawning so a cancelled reconcile cannot leave a
        // gap in which handoff sees no worker. Keep the caller's time bound.
        let Ok(cleanup) =
            tokio::time::timeout_at(deadline, self.cleanup.clone().lock_owned()).await
        else {
            return Ok(Outcome::Unavailable);
        };
        let config = (!nodes.is_empty()).then(|| {
            let path = self
                .directory
                .join(format!(".check-{}.json", uuid::Uuid::new_v4()));
            (path, build_config(nodes))
        });
        let binary = self.binary.to_owned();
        let (mut done, result) = tokio::sync::oneshot::channel();
        // Keep ownership of the files until the process is reaped, including
        // when the caller drops the future mid-write or mid-check on Windows.
        tokio::spawn(async move {
            let _cleanup = cleanup;
            let outcome = check_config(&binary, config, deadline, &mut done).await;
            let _ = done.send(outcome);
        });
        Ok(tokio::time::timeout_at(deadline, result)
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or(Outcome::Unavailable))
    }
}

async fn check_config(
    binary: &Path,
    config: Option<(PathBuf, Value)>,
    deadline: Instant,
    done: &mut tokio::sync::oneshot::Sender<Outcome>,
) -> Outcome {
    let mut command = Command::new(binary);
    command
        .arg("check")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    command.creation_flags(0x0800_0000);

    let _cleanup;
    if let Some((path, value)) = &config {
        _cleanup = RemoveOnDrop(path.clone());
        if write_config(path, value).await.is_err() {
            return Outcome::Unavailable;
        }
        command.arg("-c").arg(path);
    } else {
        command.arg("--help");
    }
    if done.is_closed() || Instant::now() >= deadline {
        return Outcome::Unavailable;
    }
    let Ok(mut child) = command.spawn() else {
        return Outcome::Unavailable;
    };
    let result = tokio::select! {
        _ = done.closed() => None,
        _ = tokio::time::sleep_until(deadline) => None,
        status = child.wait() => status.ok(),
    };
    match result {
        Some(status) if status.success() => Outcome::Accepted,
        Some(status) if config.is_some() && status.code() == Some(1) => Outcome::Rejected,
        Some(_) => Outcome::Unavailable,
        None => {
            let _ = child.start_kill();
            let _ = child.wait().await;
            Outcome::Unavailable
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(count: i64) -> Vec<Node> {
        (1..=count)
            .map(|id| (id, serde_json::json!({"type":"direct"}), 19000 + id))
            .collect()
    }

    fn checker(check: fn(&[Node]) -> Outcome) -> Checker<'static> {
        Checker {
            fake: Some(check),
            ..Checker::new(Path::new(""), Path::new(""), Arc::default())
        }
    }

    fn reject_second(nodes: &[Node]) -> Outcome {
        if nodes.iter().any(|node| node.0 == 2) {
            Outcome::Rejected
        } else {
            Outcome::Accepted
        }
    }

    #[tokio::test]
    async fn reject_one_keep_good_subset() {
        let mut checks = Preflight::default();
        let mut first = nodes(1);
        let running = checks
            .screen(&mut first, &mut checker(reject_second))
            .await
            .unwrap();
        let mut pair = nodes(2);
        let mut round = checker(reject_second);
        assert_eq!(checks.screen(&mut pair, &mut round).await.unwrap(), running);
        assert_eq!(pair.len(), 1);
        assert!(checks.permits(&running));
        assert!(!checks.permits(&fingerprint(&nodes(2))));
        assert_eq!(checks.isolated(), 1);
        assert_eq!(round.remaining, 4);
        let mut never = checker(|_| panic!("repeated a cached check"));
        assert_eq!(
            checks.screen(&mut nodes(2), &mut never).await.unwrap(),
            running
        );
        let rejected = fingerprint(&nodes(2))[1];
        checks.rejected.get_mut(&rejected).unwrap().next_at = Some(Instant::now());
        let mut retry = checker(reject_second);
        assert_eq!(
            checks.screen(&mut nodes(2), &mut retry).await.unwrap(),
            running
        );
        assert_eq!(checks.rejected[&rejected].failures, 2);

        let mut repaired = nodes(2);
        repaired[1].1 = serde_json::json!({"type":"socks"});
        let mut round = checker(|_| Outcome::Accepted);
        assert_eq!(
            checks
                .screen(&mut repaired, &mut round)
                .await
                .unwrap()
                .len(),
            2
        );
        assert_eq!(round.remaining, 7);
        assert_eq!(checks.isolated(), 0);
    }

    #[tokio::test]
    async fn all_bad_or_unavailable_never_spawns() {
        for (check, isolated) in [
            (
                (|_: &[Node]| Outcome::Rejected) as fn(&[Node]) -> Outcome,
                2,
            ),
            (|_| Outcome::Unavailable, 0),
            (
                |group| {
                    if group.len() > 1 {
                        Outcome::Rejected
                    } else {
                        Outcome::Accepted
                    }
                },
                0,
            ),
        ] {
            let mut checks = Preflight::default();
            assert!(
                checks
                    .screen(&mut nodes(2), &mut checker(check))
                    .await
                    .is_err()
            );
            assert_eq!(checks.isolated(), isolated);
            let mut never = checker(|_| panic!("retry during cooldown"));
            assert!(checks.screen(&mut nodes(2), &mut never).await.is_err());
        }
    }

    #[tokio::test]
    async fn isolation_budget_makes_progress() {
        let mut checks = Preflight::default();
        let reject_all_but_last = |group: &[Node]| {
            if group.len() == 1 && group[0].0 == 18 {
                Outcome::Accepted
            } else {
                Outcome::Rejected
            }
        };
        for next in [6, 14] {
            let mut round = checker(reject_all_but_last);
            assert_eq!(
                checks.screen(&mut nodes(18), &mut round).await,
                Err(PENDING)
            );
            assert_eq!(round.remaining, 0);
            assert_eq!(checks.scan.as_ref().unwrap().next, next);
        }
        let mut last = nodes(18);
        checks
            .screen(&mut last, &mut checker(reject_all_but_last))
            .await
            .unwrap();
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].0, 18);
        assert_eq!(checks.isolated(), 17);

        let mut changed = nodes(20);
        for node in &mut changed {
            node.2 += 100;
        }
        assert_eq!(
            checks
                .screen(&mut changed, &mut checker(reject_all_but_last))
                .await,
            Err(PENDING)
        );
        assert_eq!(
            checks
                .screen(&mut nodes(1), &mut checker(|_| Outcome::Accepted))
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(checks.scan.is_none());
        assert_eq!(checks.isolated(), 0);
    }

    #[tokio::test]
    async fn run_exit_has_independent_backoff() {
        let mut checks = Preflight::default();
        let mut round = checker(|_| Outcome::Accepted);
        let group = checks.screen(&mut nodes(1), &mut round).await.unwrap();
        checks.launch_failed(&group);
        assert!(checks.launch_cooling(&group));
        assert!(!checks.launch_cooling(&fingerprint(&nodes(2))));
        let mut never = checker(|_| panic!("run failure invalidated preflight"));
        assert_eq!(
            checks.screen(&mut nodes(1), &mut never).await,
            Err(START_FAILED)
        );
        checks.launch.get_mut(&group).unwrap().next_at = Some(Instant::now());
        assert!(checks.screen(&mut nodes(1), &mut never).await.is_ok());
        checks.launched(&group, &HashSet::from([(1, 19001)]));
        assert!(!checks.launch.contains_key(&group));
    }

    #[tokio::test]
    async fn recovery_respects_current_specs_and_independent_group_retries() {
        let mut checks = Preflight::default();
        let mut accept = checker(|_| Outcome::Accepted);
        let first = checks.screen(&mut nodes(2), &mut accept).await.unwrap();
        checks.launched(&first, &HashSet::from([(1, 19001), (2, 19002)]));

        // Node 1 changed spec, node 2 moved port and node 3 is new.
        let mut desired = nodes(3);
        desired[0].1 = serde_json::json!({"type":"socks"});
        desired[1].2 = 19102;
        let full = checks.screen(&mut desired, &mut accept).await.unwrap();
        checks.launch_failed(&full);
        let mut subset = desired.clone();
        let good = checks.screen(&mut subset, &mut accept).await.unwrap();
        assert_eq!(subset, [desired[1].clone()]);
        checks.launched(&good, &HashSet::from([(2, 19102)]));
        assert!(checks.launch_cooling(&full));

        // If recovery also fails, neither group should spin or erase the
        // other's backoff. The full group is eligible again at its deadline.
        checks.launch_failed(&good);
        assert_eq!(
            checks.screen(&mut desired, &mut accept).await,
            Err(START_FAILED)
        );
        checks.launch.get_mut(&full).unwrap().next_at = Some(Instant::now());
        assert_eq!(
            checks.screen(&mut desired, &mut accept).await.unwrap(),
            full
        );
        assert!(checks.launch_cooling(&good));
    }

    #[tokio::test]
    async fn simultaneous_launch_deadlines_preserve_recovery_backoff() {
        let mut checks = Preflight::default();
        let mut accept = checker(|_| Outcome::Accepted);
        let subset = checks.screen(&mut nodes(1), &mut accept).await.unwrap();
        checks.launched(&subset, &HashSet::from([(1, 19001)]));
        let full = checks.screen(&mut nodes(2), &mut accept).await.unwrap();
        checks.launch_failed(&full);
        assert_eq!(
            checks.screen(&mut nodes(2), &mut accept).await.unwrap(),
            subset
        );
        checks.launch_failed(&subset);

        let now = Instant::now();
        checks.launch.get_mut(&full).unwrap().next_at = Some(now);
        checks.launch.get_mut(&subset).unwrap().next_at = Some(now);
        assert_eq!(
            checks.screen(&mut nodes(2), &mut accept).await.unwrap(),
            full
        );
        checks.launch_failed(&full);
        assert_eq!(
            checks.screen(&mut nodes(2), &mut accept).await.unwrap(),
            subset
        );
        checks.launch_failed(&subset);
        for group in [&full, &subset] {
            let retry = &checks.launch[group];
            assert_eq!(retry.failures, 2);
            assert!(retry.next_at.unwrap() >= now + Duration::from_secs(60));
        }
    }
}
