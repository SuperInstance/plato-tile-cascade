#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

use std::collections::{HashMap, HashSet, VecDeque};

/// A directed dependency edge `from → to`: `to` depends on `from`.
///
/// Plain data; no [`TileCascade`] method takes or returns it. It exists so
/// callers can store or serialise edge lists in a named shape.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Dependency {
    /// Upstream tile id (the one that changes).
    pub from: String,
    /// Downstream tile id (the one that must react).
    pub to: String,
}

/// One entry in a [`CascadeResult`] event log.
#[derive(Debug, Clone, PartialEq)]
pub enum CascadeEvent {
    /// The tile was updated (the root of [`TileCascade::update_tile`], or a
    /// dependent when auto-invalidation is off).
    Updated {
        /// Tile id.
        tile_id: String,
    },
    /// The tile was marked invalid.
    Invalidated {
        /// Tile id.
        tile_id: String,
        /// Human-readable cause, e.g. `"upstream a updated"`.
        reason: String,
    },
    /// Reserved: no operation in this release emits this variant
    /// ([`TileCascade::revalidate`] returns nothing).
    Revalidated {
        /// Tile id.
        tile_id: String,
    },
}

/// Result of one cascade propagation.
#[derive(Debug, Clone)]
pub struct CascadeResult {
    /// Events in BFS order: the root first, then dependents by
    /// non-decreasing depth.
    pub events: Vec<CascadeEvent>,
    /// Number of distinct tiles touched, see each method for whether the
    /// root counts.
    pub affected_count: usize,
    /// Largest BFS depth (edge count of a shortest path from the root)
    /// among touched dependents; 0 when there are none.
    pub max_depth_reached: usize,
}

/// A directed dependency graph over string tile ids with an invalidation
/// set.
///
/// Edges are a set: adding an existing edge is a no-op. The node set is
/// "every tile that appears in at least one current edge"; removing a
/// tile's last edge removes it from the graph (but not from the
/// invalidation set).
#[derive(Debug, Clone)]
pub struct TileCascade {
    graph: HashMap<String, Vec<String>>, // tile -> downstream dependents
    reverse: HashMap<String, Vec<String>>, // tile -> upstream dependencies
    invalidated: HashSet<String>,
    auto_invalidate: bool,
}

impl TileCascade {
    /// Empty graph, empty invalidation set, auto-invalidation on.
    pub fn new() -> Self {
        Self {
            graph: HashMap::new(),
            reverse: HashMap::new(),
            invalidated: HashSet::new(),
            auto_invalidate: true,
        }
    }

    /// Add the edge `upstream → downstream` (`downstream` depends on
    /// `upstream`). Idempotent: a repeated edge is not stored twice.
    /// Self-loops (`a → a`) are accepted and make [`Self::has_cycle`] true.
    /// Never panics. O(out-degree + in-degree).
    pub fn add_dependency(&mut self, upstream: &str, downstream: &str) {
        let out = self.graph.entry(upstream.to_string()).or_default();
        if out.iter().any(|d| d == downstream) {
            return;
        }
        out.push(downstream.to_string());
        self.reverse
            .entry(downstream.to_string())
            .or_default()
            .push(upstream.to_string());
    }

    /// Remove the edge `upstream → downstream` if present; absent edges are
    /// a no-op. Tiles left with no edges leave the node set. Never panics.
    pub fn remove_dependency(&mut self, upstream: &str, downstream: &str) {
        if let Some(deps) = self.graph.get_mut(upstream) {
            deps.retain(|d| d != downstream);
            if deps.is_empty() {
                self.graph.remove(upstream);
            }
        }
        if let Some(deps) = self.reverse.get_mut(downstream) {
            deps.retain(|d| d != upstream);
            if deps.is_empty() {
                self.reverse.remove(downstream);
            }
        }
    }

    /// Propagate an update from `tile_id` to every transitive dependent, in
    /// breadth-first order.
    ///
    /// Events: `Updated { tile_id }` for the root, then one event per
    /// distinct reachable dependent — `Invalidated` (and the dependent is
    /// added to the invalidation set) when auto-invalidation is on,
    /// `Updated` when it is off. The root's own invalidation mark is not
    /// changed. If the root lies on a cycle it is reachable from itself
    /// and therefore also appears as a dependent.
    ///
    /// `affected_count` counts dependents only (not the root). Unknown
    /// tiles yield one `Updated` event and `affected_count == 0`. Never
    /// panics. O(V + E) over the reachable subgraph.
    pub fn update_tile(&mut self, tile_id: &str) -> CascadeResult {
        let mut events = vec![CascadeEvent::Updated {
            tile_id: tile_id.to_string(),
        }];
        let reached = self.bfs_with_depth(tile_id);
        let max_depth = reached.iter().map(|(_, d)| *d).max().unwrap_or(0);
        for (current, _) in &reached {
            if self.auto_invalidate {
                events.push(CascadeEvent::Invalidated {
                    tile_id: current.clone(),
                    reason: format!("upstream {} updated", tile_id),
                });
                self.invalidated.insert(current.clone());
            } else {
                events.push(CascadeEvent::Updated {
                    tile_id: current.clone(),
                });
            }
        }
        CascadeResult {
            affected_count: reached.len(),
            max_depth_reached: max_depth,
            events,
        }
    }

    /// Mark `tile_id` and every transitive dependent invalid.
    ///
    /// Events: `Invalidated { reason: "manually invalidated" }` for the
    /// root, then `Invalidated { reason: "cascade from <root>" }` for each
    /// distinct dependent other than the root, in BFS order.
    /// `affected_count` counts the root plus those dependents (each tile
    /// once, even when the root is on a cycle); `max_depth_reached` is the
    /// true BFS depth. Ignores the auto-invalidation flag. Never panics.
    pub fn invalidate_tile(&mut self, tile_id: &str) -> CascadeResult {
        self.invalidated.insert(tile_id.to_string());
        let mut events = vec![CascadeEvent::Invalidated {
            tile_id: tile_id.to_string(),
            reason: "manually invalidated".to_string(),
        }];
        let reached: Vec<(String, usize)> = self
            .bfs_with_depth(tile_id)
            .into_iter()
            .filter(|(t, _)| t != tile_id)
            .collect();
        let max_depth = reached.iter().map(|(_, d)| *d).max().unwrap_or(0);
        for (dep, _) in &reached {
            self.invalidated.insert(dep.clone());
            events.push(CascadeEvent::Invalidated {
                tile_id: dep.clone(),
                reason: format!("cascade from {}", tile_id),
            });
        }
        CascadeResult {
            affected_count: reached.len() + 1,
            max_depth_reached: max_depth,
            events,
        }
    }

    /// Remove `tile_id`'s invalidation mark. Does not touch dependents and
    /// emits no event. No-op if the tile was not invalid.
    pub fn revalidate(&mut self, tile_id: &str) {
        self.invalidated.remove(tile_id);
    }

    /// Every tile reachable from `tile_id` by one or more edges, each once,
    /// in BFS order. Includes `tile_id` itself iff it lies on a cycle.
    /// O(V + E).
    pub fn downstream(&self, tile_id: &str) -> Vec<String> {
        self.bfs_with_depth(tile_id)
            .into_iter()
            .map(|(t, _)| t)
            .collect()
    }

    /// Direct (one-edge) upstream dependencies of `tile_id`, in insertion
    /// order. Not transitive. Empty for unknown tiles.
    pub fn upstream(&self, tile_id: &str) -> Vec<String> {
        self.reverse.get(tile_id).cloned().unwrap_or_default()
    }

    /// `true` iff the graph contains a directed cycle (self-loops count).
    /// Equivalent to `self.topological_sort().is_none()`; iterative, so no
    /// recursion-depth limit. O(V + E).
    pub fn has_cycle(&self) -> bool {
        self.topological_sort().is_none()
    }

    /// Kahn's algorithm. `Some(order)` with every node, upstream before
    /// downstream, when the graph is acyclic; `None` when it has a cycle.
    /// The order among independent tiles is unspecified (it follows
    /// `HashMap` iteration). Empty graph gives `Some(vec![])`. O(V + E).
    pub fn topological_sort(&self) -> Option<Vec<String>> {
        let mut in_degree: HashMap<&str, usize> = HashMap::new();
        for (node, deps) in &self.graph {
            in_degree.entry(node).or_insert(0);
            for dep in deps {
                *in_degree.entry(dep).or_insert(0) += 1;
            }
        }
        let total = in_degree.len();

        let mut queue: VecDeque<&str> = in_degree
            .iter()
            .filter(|(_, &deg)| deg == 0)
            .map(|(&n, _)| n)
            .collect();

        let mut result = Vec::with_capacity(total);
        while let Some(node) = queue.pop_front() {
            result.push(node.to_string());
            if let Some(deps) = self.graph.get(node) {
                for dep in deps {
                    if let Some(deg) = in_degree.get_mut(dep.as_str()) {
                        *deg -= 1;
                        if *deg == 0 {
                            queue.push_back(dep);
                        }
                    }
                }
            }
        }

        if result.len() == total {
            Some(result)
        } else {
            None
        }
    }

    /// The invalidation set, sorted lexicographically.
    pub fn invalidated_tiles(&self) -> Vec<String> {
        let mut v: Vec<String> = self.invalidated.iter().cloned().collect();
        v.sort();
        v
    }

    /// `true` iff `tile_id` is currently marked invalid.
    pub fn is_invalidated(&self, tile_id: &str) -> bool {
        self.invalidated.contains(tile_id)
    }

    /// Empty the invalidation set. Edges are untouched.
    pub fn clear_invalidations(&mut self) {
        self.invalidated.clear();
    }

    /// Choose what [`Self::update_tile`] does to dependents: `true`
    /// (default) marks them invalid, `false` only reports them as
    /// `Updated`.
    pub fn set_auto_invalidate(&mut self, enabled: bool) {
        self.auto_invalidate = enabled;
    }

    /// BFS from `root` over one-or-more-edge paths; each reachable tile
    /// once with its shortest-path depth (>= 1).
    fn bfs_with_depth(&self, root: &str) -> Vec<(String, usize)> {
        let mut visited: HashSet<&str> = HashSet::new();
        let mut queue: VecDeque<(&str, usize)> = VecDeque::new();
        let mut out = Vec::new();
        if let Some(deps) = self.graph.get(root) {
            for dep in deps {
                queue.push_back((dep, 1));
            }
        }
        while let Some((current, depth)) = queue.pop_front() {
            if !visited.insert(current) {
                continue;
            }
            out.push((current.to_string(), depth));
            if let Some(deps) = self.graph.get(current) {
                for dep in deps {
                    if !visited.contains(dep.as_str()) {
                        queue.push_back((dep, depth + 1));
                    }
                }
            }
        }
        out
    }
}

impl Default for TileCascade {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_add_dependency() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.add_dependency("a", "c");
        assert_eq!(c.downstream("a").len(), 2);
    }

    #[test]
    fn test_update_cascade() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.add_dependency("b", "c");
        let result = c.update_tile("a");
        assert_eq!(result.affected_count, 2);
        assert!(result
            .events
            .iter()
            .any(|e| matches!(e, CascadeEvent::Invalidated { tile_id, .. } if tile_id == "b")));
    }

    #[test]
    fn test_invalidate_cascade() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.add_dependency("b", "c");
        c.invalidate_tile("a");
        let inv = c.invalidated_tiles();
        assert!(inv.contains(&"a".to_string()));
        assert!(inv.contains(&"b".to_string()));
        assert!(inv.contains(&"c".to_string()));
    }

    #[test]
    fn test_revalidate() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.invalidate_tile("a");
        c.revalidate("a");
        assert!(!c.invalidated_tiles().contains(&"a".to_string()));
    }

    #[test]
    fn test_downstream() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.add_dependency("b", "c");
        c.add_dependency("a", "d");
        let down = c.downstream("a");
        assert_eq!(down.len(), 3);
    }

    #[test]
    fn test_upstream() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.add_dependency("c", "b");
        let up = c.upstream("b");
        assert_eq!(up.len(), 2);
    }

    #[test]
    fn test_cycle_detection() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.add_dependency("b", "c");
        c.add_dependency("c", "a");
        assert!(c.has_cycle());
    }

    #[test]
    fn test_no_cycle() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.add_dependency("b", "c");
        assert!(!c.has_cycle());
    }

    #[test]
    fn test_topological_sort() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.add_dependency("a", "c");
        c.add_dependency("b", "d");
        let sorted = c.topological_sort().unwrap();
        let a_pos = sorted.iter().position(|x| x == "a").unwrap();
        let b_pos = sorted.iter().position(|x| x == "b").unwrap();
        let d_pos = sorted.iter().position(|x| x == "d").unwrap();
        assert!(a_pos < b_pos);
        assert!(b_pos < d_pos);
    }

    #[test]
    fn test_topological_sort_cycle_returns_none() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.add_dependency("b", "a");
        assert!(c.topological_sort().is_none());
    }

    #[test]
    fn test_remove_dependency() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.remove_dependency("a", "b");
        assert_eq!(c.downstream("a").len(), 0);
    }

    #[test]
    fn test_auto_invalidate_toggle() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.set_auto_invalidate(false);
        let result = c.update_tile("a");
        assert!(!result
            .events
            .iter()
            .any(|e| matches!(e, CascadeEvent::Invalidated { .. })));
    }

    #[test]
    fn test_clear_invalidations() {
        let mut c = TileCascade::new();
        c.add_dependency("a", "b");
        c.invalidate_tile("a");
        c.clear_invalidations();
        assert!(c.invalidated_tiles().is_empty());
    }
}
