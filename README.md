# plato-tile-cascade

A directed dependency graph over string tile ids that, when one tile
changes, finds every transitive dependent by breadth-first search and
marks it invalid — plus Kahn topological sort and cycle detection.
Zero dependencies, `std` only.

```toml
[dependencies]
plato-tile-cascade = "0.1.1"
```

## Why it exists

When tile `a` changes, which other tiles are now stale, and in what
order may they be rebuilt? This crate answers exactly that for an
in-memory graph of `String` ids: reachability (who is affected),
shortest-path depth (how far the change travelled), an invalidation set
(who is stale right now), and a topological order (a safe rebuild
order).

What it deliberately is not:

- **Not a build system or scheduler.** It never recomputes a tile; it
  only reports and marks. Rebuilding, and calling `revalidate` when
  done, is the caller's job.
- **Not a general graph library.** No weights, no edge payloads, no
  shortest paths beyond BFS depth, no persistence. For those use
  [`petgraph`](https://crates.io/crates/petgraph) (0.8.3 on crates.io,
  checked 2026-12-27).
- **Not concurrent.** `&mut self` mutation, no interior locking.

## Theory

**Definitions.** The graph is a set of directed edges `u → v`, read
"`v` depends on `u`" (`u` is upstream, `v` downstream). Edges are a
*set*: `add_dependency(u, v)` twice stores one edge. The *node set* is
the set of tiles appearing in at least one current edge; removing a
tile's last edge removes it. The *invalidation set* is a separate set of
ids, not required to be nodes.

**Reachability.** `downstream(t)` is the set of tiles reachable from `t`
by a path of **one or more** edges, each listed once in BFS order. So
`t ∈ downstream(t)` iff `t` lies on a cycle (including a self-loop
`t → t`). The *depth* of a dependent is the length of a shortest path
from the root; `max_depth_reached` is the maximum depth over the
dependents touched, 0 if none.

**Invariants (each pinned in `tests/textbook_invariants.rs`):**

1. Topological order: if `topological_sort()` returns `Some(order)`,
   then `order` contains every node exactly once and `pos(u) < pos(v)`
   for every edge `u → v`.
2. `topological_sort()` is `None` iff the graph has a directed cycle
   (Kahn's theorem: a finite digraph admits a topological order iff it
   is acyclic). `has_cycle()` is defined as `topological_sort().is_none()`.
3. `update_tile(t)` with auto-invalidation on leaves
   `invalidated ⊇ downstream(t)` and does not change `t`'s own mark.
4. `invalidate_tile(t)` leaves `invalidated ⊇ {t} ∪ downstream(t)`;
   `affected_count = |{t} ∪ downstream(t)|`, each tile counted once.
5. No operation in this release emits `CascadeEvent::Revalidated`.

All traversals are O(V + E) and iterative (no recursion-depth limit;
a 200 000-link chain is tested).

**Conventions.** Tile ids are compared as exact byte strings (no
trimming, no case folding). Unknown ids are not errors: they behave as
isolated tiles. The order among independent tiles in
`topological_sort` follows `HashMap` iteration and is unspecified;
`invalidated_tiles` is sorted lexicographically.

## Worked example

Diamond `a → b`, `a → c`, `b → d`, `c → d`. Updating `a` reaches
`b, c` at depth 1 and `d` at depth 2 (once, though two paths lead
there): 3 dependents, depth 2, 4 events (root + 3).

```rust
use plato_tile_cascade::{CascadeEvent, TileCascade};

let mut c = TileCascade::new();
c.add_dependency("a", "b");
c.add_dependency("a", "c");
c.add_dependency("b", "d");
c.add_dependency("c", "d");

let r = c.update_tile("a");
assert_eq!(r.affected_count, 3);      // b, c, d — root not counted
assert_eq!(r.max_depth_reached, 2);   // a → b → d
assert_eq!(r.events.len(), 4);
assert_eq!(r.events[0], CascadeEvent::Updated { tile_id: "a".into() });
assert_eq!(c.invalidated_tiles(), vec!["b", "c", "d"]);
assert!(!c.is_invalidated("a"));

// A safe rebuild order exists because the graph is acyclic.
let order = c.topological_sort().unwrap();
assert_eq!(order.first().map(String::as_str), Some("a"));
assert_eq!(order.last().map(String::as_str), Some("d"));

// Rebuild d, then mark it fresh.
c.revalidate("d");
assert_eq!(c.invalidated_tiles(), vec!["b", "c"]);

// Manual invalidation counts the root: {a, b, c, d}.
let r = c.invalidate_tile("a");
assert_eq!((r.affected_count, r.max_depth_reached), (4, 2));

// Closing a loop makes the order impossible.
c.add_dependency("d", "a");
assert!(c.has_cycle());
assert!(c.topological_sort().is_none());
```

## API guide

All on `TileCascade` (also `Default`, `Clone`, `Debug`). Nothing in the
crate panics, returns `Result`, or performs I/O; the only `Option` is
`topological_sort`.

| Signature | Does | Failure mode / edge case |
|---|---|---|
| `fn new() -> Self` | empty graph, auto-invalidate on | — |
| `fn add_dependency(&mut self, upstream: &str, downstream: &str)` | insert edge (idempotent) | self-loops accepted |
| `fn remove_dependency(&mut self, upstream: &str, downstream: &str)` | delete edge | absent edge: no-op |
| `fn update_tile(&mut self, tile_id: &str) -> CascadeResult` | BFS from root; mark dependents invalid (or report `Updated` if auto-invalidate off) | unknown id: 1 event, `affected_count` 0; `affected_count` excludes root |
| `fn invalidate_tile(&mut self, tile_id: &str) -> CascadeResult` | mark root + dependents invalid | ignores auto-invalidate flag; `affected_count` includes root |
| `fn revalidate(&mut self, tile_id: &str)` | clear one mark | not transitive; emits nothing |
| `fn downstream(&self, tile_id: &str) -> Vec<String>` | transitive dependents, BFS order | includes root iff root is on a cycle |
| `fn upstream(&self, tile_id: &str) -> Vec<String>` | **direct** dependencies only | not transitive; empty for unknown |
| `fn has_cycle(&self) -> bool` | cycle test | — |
| `fn topological_sort(&self) -> Option<Vec<String>>` | Kahn order | `None` iff cyclic; empty graph → `Some(vec![])` |
| `fn invalidated_tiles(&self) -> Vec<String>` | invalidation set, sorted | — |
| `fn is_invalidated(&self, tile_id: &str) -> bool` | membership | — |
| `fn clear_invalidations(&mut self)` | empty the set | edges untouched |
| `fn set_auto_invalidate(&mut self, enabled: bool)` | toggle `update_tile` behaviour | — |

`CascadeResult { events: Vec<CascadeEvent>, affected_count: usize,
max_depth_reached: usize }`. `CascadeEvent` is `Updated { tile_id }`,
`Invalidated { tile_id, reason }`, or `Revalidated { tile_id }`
(reserved, never emitted). `Dependency { from, to }` is a plain data
struct not consumed by any method.

## Honest limitations

- In-memory only; no serialisation of the graph.
- `add_dependency` is O(out-degree) because of the duplicate check, so
  building a node with *k* dependents costs O(k²).
- `update_tile` on a tile that lies on a cycle invalidates the root
  too (it is its own dependent). Invalidation and update events carry
  a free-text `reason`, not a structured cause.
- Topological order among independent tiles is not deterministic across
  runs (`HashMap` iteration order).
- The invalidation set is not cleaned when edges are removed.

Errors corrected in 0.1.1 (each pinned by a regression test):
`invalidate_tile` reported `max_depth_reached` as 0 or 1 whatever the
real depth, and double-counted the root on cycles; repeated
`add_dependency` stored duplicate edges (so `upstream` listed a tile
twice); removing a tile's last edge left a phantom node in
`topological_sort`; `has_cycle` recursed per link and could overflow the
stack on long chains.

## Not this? Look next

- Need weighted graphs, shortest paths, SCCs, or graph serialisation?
  Use [`petgraph`](https://crates.io/crates/petgraph) — this crate has
  only reachability, BFS depth and topological order.
- Need to split one tile into pieces rather than track dependencies
  between tiles? Use
  [plato-tile-split](https://github.com/SuperInstance/plato-tile-split).
- Need bulk import/export/validation of tiles? Use
  [plato-tile-batch](https://github.com/SuperInstance/plato-tile-batch).
- Need to put tiles on the wire (JSON, fixed 384-byte binary, base64)?
  Use [plato-tile-encoder](https://github.com/SuperInstance/plato-tile-encoder).

## Goes with

Recipe: decode tiles with
[plato-tile-encoder](https://github.com/SuperInstance/plato-tile-encoder)
(`EncodedTile` with a `pub id: String`) → register edges here with
`add_dependency(&upstream.id, &downstream.id)` → on a change call
`update_tile(&id)` → rebuild in `topological_sort()` order, filtered by
`is_invalidated`, calling `revalidate` after each rebuild. The handoff
type is the tile id as `&str`; output is `Vec<String>` of ids.
[plato-tile-batch](https://github.com/SuperInstance/plato-tile-batch)
can drive the rebuild loop over the invalidated set.

## Help improve / expand

- **Deterministic topological order.** In `topological_sort`, seed and
  feed the queue in sorted order (e.g. a `BTreeSet` frontier). Done
  when a test asserting the exact order for the README diamond
  (`["a","b","c","d"]`) passes under `cargo test --all-targets`.
- **Emit `Revalidated`.** Add `fn try_revalidate(&mut self, id: &str)
  -> Option<CascadeEvent>` returning `Some(Revalidated)` iff the mark
  was present; pin both branches in `tests/textbook_invariants.rs`.
- **Transitive upstream.** Add `fn upstream_all(&self, id: &str) ->
  Vec<String>` (BFS over `reverse`); pin that `v ∈ upstream_all(u)` iff
  `u ∈ downstream(v)` on a random graph sweep.

## References

- Kahn, A. B. (1962). Topological sorting of large networks.
  *Communications of the ACM* 5(11), 558–562.
- Cormen, Leiserson, Rivest, Stein (2009). *Introduction to
  Algorithms*, 3rd ed., MIT Press — §22.2 (BFS, shortest-path depth),
  §22.4 (topological sort).

MIT licensed. No dependencies.
