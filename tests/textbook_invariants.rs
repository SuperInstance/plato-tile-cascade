//! Invariants stated in the README, plus regression pins for corrected errors.

use plato_tile_cascade::{CascadeEvent, TileCascade};

fn chain(n: usize) -> TileCascade {
    let mut c = TileCascade::new();
    for i in 0..n {
        c.add_dependency(&format!("t{i}"), &format!("t{}", i + 1));
    }
    c
}

/// Regression: `invalidate_tile` reported `max_depth_reached` as 0 or 1
/// regardless of the real depth. A chain a→b→c→d has depth 3.
#[test]
fn invalidate_reports_true_depth() {
    let mut c = TileCascade::new();
    c.add_dependency("a", "b");
    c.add_dependency("b", "c");
    c.add_dependency("c", "d");
    let r = c.invalidate_tile("a");
    assert_eq!(r.max_depth_reached, 3);
    assert_eq!(r.affected_count, 4);
    assert_eq!(r.events.len(), 4);
}

/// Regression: on a cycle, `invalidate_tile` counted the root twice
/// (once as root, once as its own dependent).
#[test]
fn invalidate_on_cycle_counts_root_once() {
    let mut c = TileCascade::new();
    c.add_dependency("a", "b");
    c.add_dependency("b", "a");
    let r = c.invalidate_tile("a");
    assert_eq!(r.affected_count, 2);
    assert_eq!(r.events.len(), 2);
}

/// Regression: duplicate `add_dependency` stored the edge twice, so
/// `upstream` returned duplicates.
#[test]
fn add_dependency_is_idempotent() {
    let mut c = TileCascade::new();
    c.add_dependency("a", "b");
    c.add_dependency("a", "b");
    assert_eq!(c.upstream("b"), vec!["a".to_string()]);
    assert_eq!(c.downstream("a"), vec!["b".to_string()]);
}

/// Regression: removing the last edge left an empty upstream entry, so
/// `topological_sort` still listed the orphan upstream tile but not the
/// orphan downstream tile.
#[test]
fn removing_last_edge_empties_node_set() {
    let mut c = TileCascade::new();
    c.add_dependency("a", "b");
    c.remove_dependency("a", "b");
    assert_eq!(c.topological_sort(), Some(vec![]));
}

/// Regression: `has_cycle` recursed once per chain link; a long chain
/// must not overflow the stack.
#[test]
fn has_cycle_long_chain_no_overflow() {
    let c = chain(200_000);
    assert!(!c.has_cycle());
}

#[test]
fn self_loop_is_a_cycle() {
    let mut c = TileCascade::new();
    c.add_dependency("a", "a");
    assert!(c.has_cycle());
    assert_eq!(c.downstream("a"), vec!["a".to_string()]);
}

#[test]
fn topological_order_respects_every_edge() {
    let mut c = TileCascade::new();
    let edges = [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d"), ("d", "e")];
    for (u, v) in edges {
        c.add_dependency(u, v);
    }
    let order = c.topological_sort().expect("acyclic");
    assert_eq!(order.len(), 5);
    let pos = |t: &str| order.iter().position(|x| x == t).expect("present");
    for (u, v) in edges {
        assert!(pos(u) < pos(v));
    }
}

#[test]
fn has_cycle_matches_topological_sort() {
    let mut c = chain(5);
    assert_eq!(c.has_cycle(), c.topological_sort().is_none());
    c.add_dependency("t5", "t0");
    assert!(c.has_cycle());
    assert!(c.topological_sort().is_none());
}

/// Worked example in the README: diamond a→{b,c}→d.
#[test]
fn diamond_worked_example() {
    let mut c = TileCascade::new();
    c.add_dependency("a", "b");
    c.add_dependency("a", "c");
    c.add_dependency("b", "d");
    c.add_dependency("c", "d");
    let r = c.update_tile("a");
    assert_eq!(r.affected_count, 3);
    assert_eq!(r.max_depth_reached, 2);
    assert_eq!(r.events.len(), 4);
    assert_eq!(
        r.events[0],
        CascadeEvent::Updated {
            tile_id: "a".into()
        }
    );
    assert_eq!(c.invalidated_tiles(), vec!["b", "c", "d"]);
    assert!(!c.is_invalidated("a"));
}

#[test]
fn unknown_tile_update_is_root_only() {
    let mut c = TileCascade::new();
    let r = c.update_tile("ghost");
    assert_eq!(r.affected_count, 0);
    assert_eq!(r.max_depth_reached, 0);
    assert_eq!(r.events.len(), 1);
}

#[test]
fn no_operation_emits_revalidated() {
    let mut c = TileCascade::new();
    c.add_dependency("a", "b");
    let mut all = c.update_tile("a").events;
    all.extend(c.invalidate_tile("a").events);
    c.revalidate("b");
    assert!(!all
        .iter()
        .any(|e| matches!(e, CascadeEvent::Revalidated { .. })));
}
