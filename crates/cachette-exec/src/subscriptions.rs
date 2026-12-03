//! Subscriptions `(repo, lineage, task, generation)` and the strict order of generations.

use std::collections::HashMap;
use std::path::PathBuf;

use cachette_core::protocol::LineageSpec;

/// Someone waiting for a job. A job is cancelled only when its last subscription is gone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Subscription {
    /// `None` for an anonymous run, which nothing supersedes.
    pub(crate) lineage: Option<LineageSpec>,
    /// Never removed by a newer generation.
    pub(crate) protected: bool,
    /// Worktree of the subscriber, for `--watch-head`.
    pub(crate) repo_root: PathBuf,
    /// `HEAD` of the worktree when it subscribed, when it asked to be watched.
    pub(crate) head: Option<String>,
}

impl Subscription {
    /// Whether a supersede of `target` removes this subscription.
    pub(crate) fn superseded_by(&self, target: &LineageSpec) -> bool {
        !self.protected
            && self.lineage.as_ref().is_some_and(|own| {
                own.repo == target.repo
                    && own.lineage == target.lineage
                    && (target.task.is_empty() || own.task == target.task)
                    && own.generation < target.generation
            })
    }
}

/// Outcome of presenting a generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Order {
    /// A generation older than one already seen: ignore it.
    Stale,
    /// The newest generation seen so far, or the same one again.
    Current,
}

/// The highest generation seen per `(repo, lineage, task)`.
#[derive(Debug, Default)]
pub(crate) struct Generations {
    seen: HashMap<(String, String, String), u64>,
}

impl Generations {
    fn key(lineage: &LineageSpec) -> (String, String, String) {
        (
            lineage.repo.clone(),
            lineage.lineage.clone(),
            lineage.task.clone(),
        )
    }

    /// Records `lineage.generation` unless a newer one was seen. Idempotent for equal ones.
    pub(crate) fn observe(&mut self, lineage: &LineageSpec) -> Order {
        let entries: Vec<_> = if lineage.task.is_empty() {
            self.seen
                .iter()
                .filter(|((repo, name, _), _)| *repo == lineage.repo && *name == lineage.lineage)
                .map(|(key, _)| key.clone())
                .collect()
        } else {
            vec![Self::key(lineage)]
        };
        let newest = entries
            .iter()
            .filter_map(|k| self.seen.get(k))
            .max()
            .copied()
            .unwrap_or(0);
        if lineage.generation < newest {
            return Order::Stale;
        }
        if lineage.task.is_empty() {
            for key in entries {
                self.seen.insert(key, lineage.generation);
            }
        } else {
            self.seen.insert(Self::key(lineage), lineage.generation);
        }
        Order::Current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lineage(lineage: &str, task: &str, generation: u64) -> LineageSpec {
        LineageSpec {
            repo: "demo-repo".to_owned(),
            lineage: lineage.to_owned(),
            task: task.to_owned(),
            generation,
            protected_ref: false,
        }
    }

    fn sub(l: LineageSpec) -> Subscription {
        Subscription {
            lineage: Some(l),
            protected: false,
            repo_root: PathBuf::new(),
            head: None,
        }
    }

    fn protected_sub(l: LineageSpec) -> Subscription {
        Subscription {
            protected: true,
            ..sub(l)
        }
    }

    #[test]
    fn delayed_generations_are_stale_and_equal_ones_idempotent() {
        let mut gens = Generations::default();
        assert_eq!(gens.observe(&lineage("pr-42", "test", 2)), Order::Current);
        assert_eq!(gens.observe(&lineage("pr-42", "test", 2)), Order::Current);
        assert_eq!(gens.observe(&lineage("pr-42", "test", 0)), Order::Stale);
        assert_eq!(gens.observe(&lineage("pr-42", "test", 1)), Order::Stale);
        assert_eq!(
            gens.observe(&lineage("pr-67", "test", 1)),
            Order::Current,
            "other lineage"
        );
        assert_eq!(
            gens.observe(&lineage("pr-42", "lint", 1)),
            Order::Current,
            "other task"
        );
        assert_eq!(
            gens.observe(&lineage("pr-42", "", 2)),
            Order::Current,
            "every task"
        );
        assert_eq!(gens.observe(&lineage("pr-42", "", 1)), Order::Stale);
    }

    #[test]
    fn only_older_unprotected_subscriptions_of_the_lineage_are_removed() {
        let target = lineage("pr-42", "test", 3);
        assert!(sub(lineage("pr-42", "test", 2)).superseded_by(&target));
        assert!(!sub(lineage("pr-42", "test", 3)).superseded_by(&target));
        assert!(!protected_sub(lineage("pr-42", "test", 2)).superseded_by(&target));
        assert!(!sub(lineage("pr-67", "test", 1)).superseded_by(&target));
        assert!(!sub(lineage("pr-42", "lint", 1)).superseded_by(&target));
        assert!(sub(lineage("pr-42", "lint", 1)).superseded_by(&lineage("pr-42", "", 3)));
        let anonymous = Subscription {
            lineage: None,
            ..sub(target.clone())
        };
        assert!(!anonymous.superseded_by(&target));
    }
}
