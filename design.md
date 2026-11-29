# Cordis in Rust: Design

This document describes a native Rust realization of the context paradigm from *A Programming Paradigm for Spatiotemporal Composability* (Shi, Zhang, Cui; arXiv:2608.25512), and an agent harness built on it. It does not aim for compatibility with the TypeScript Cordis implementation.

## Thesis

TypeScript Cordis enforces the paper's guarantees with runtime machinery: a `Proxy` that mediates every context access, an explicit effect accumulator, and a string-keyed event bus. In Rust, language features replace most of that machinery:

- **Revertible effects** are values whose drop or async close is the inverse, handed to the fiber's undo list.
- **Effect iterators** are `async fn`.
- **Coeffect specifications** are associated types.
- **Coeffect provisions** are checked coercions to `Arc<dyn Trait>`.
- **Event names** are types, so payloads and dispatch modes are checked at compile time.

The runtime keeps only what is inherently dynamic: an orchestrator that activates and deactivates components as providers and configuration change.

Rust fixes the *vocabulary* at compile time: which service traits exist, which component types exist, and what each one declares. Configuration still decides the *composition*: which components run, with what configuration, and so which implementation serves each key.

This document also describes parts that do not exist yet; each is marked *(planned)*. The [README](README.md) lists what is implemented.

## Concept mapping

| Paper concept | Rust realization |
|---|---|
| Key *k* with value type *V_k* | A type implementing `Key`, with `Key::Value` as *V_k* |
| Component (*d*, *p*, *e*), Def 48 | A type implementing `Component`, with *d* and *p* declared by `#[component]` |
| Revertible effect and inverse, §3.1 | A value implementing `Dispose` (a `Guard`, a Tokio `JoinHandle`, an async closure), handed to the fiber with `cx.on_dispose` |
| Accumulator φ | The undo list of the fiber run, held by the orchestrator |
| Effect iterator and iteration boundaries, Def 17 | `async fn activate`, which always runs to its end: an `.await` can sit between an effect and its inverse, so the runtime never stops it there (an inertial host, §4.4). `cx.cancelled()` tells it to finish early |
| Fiber and fiber tree, Defs 49 and 50 | One configured instance of a component, owned by the orchestrator; a child records the activation it was instantiated under |
| Instantiation and retirement, Def 52 | `cx.plugin::<C>(config)` (and `cx.provide::<K>`, `cx.when::<K>`, `cx.optional::<K>()`); the orchestrator retires a child when its parent's activation ends (O-Retire) |
| Target view and committed view, Def 53 | `View`: the provider of each dependency key, as a fiber and one activation of it |
| Satisfaction and `notify`, Def 22 | The orchestrator's settle step |
| The "relied upon" guard, Def 54 | Per-fiber count of committed views that name the fiber |
| Derived realization, Def 23 | `Scope`: a context derived from a `Cx` or the `App`, discarded by dropping it |
| Isolation, Defs 24 and 25 | `cx.isolate::<K>()`: the table is keyed by (key, `Realm`), and a fiber's realms are fixed at insertion |
| Interception, Defs 26 and 27 | `cx.intercept::<K>(\|v\| ...)`: a closure that remaps the provider value for consumers under the scope |
| Service multiplexing, §6.2 | *(planned)* Cardinality declared on the key: `one` or `many`. Today every key has one provider at a time |
| Dependency typing and versioning, §6.6 | `TypeId` keys plus trait upcasting between interface versions |
| Cordis events | Types implementing `Event`, dispatched through the built-in `Events` bus |

## Keys

A consumer and a provider never name each other. They meet at a **key**: a named slot with a declared value type.

In TypeScript Cordis a key is a string (`'tools'`), and the value's type is only asserted by declaration merging. In Rust a key is a **type**. The registry is a map from the key's `TypeId` to a value of the key's declared type:

```rust
pub trait Key: 'static {
    type Value: ?Sized + Send + Sync + 'static; // consumers receive Arc<Self::Value>
    const NAME: &'static str;                   // configuration and diagnostics only
}

pub trait Tools: Send + Sync { fn register(&self, name: &str) -> Guard; }
key!(dyn Tools = "tools");   // impl Key for dyn Tools { type Value = dyn Tools; ... }
```

- **The consumer names only the interface.** `cx.deps().tools` is an `Arc<dyn Tools>`; which implementation stands behind it is decided at runtime.
- **The lookup returns the declared type.** The key is the type, so user code contains no casts. The registry downcasts once internally, and that downcast cannot fail because only a provision of `K` writes under `TypeId::of::<K>()`.
- **No collisions, no silent drift.** The `TypeId` of `dyn Tools` includes its defining crate. Unrelated crates cannot collide, and two semver-incompatible versions of one crate are two different keys.
- **A key is not always an interface.** A marker type can name a second slot that uses the same interface:

```rust
pub struct ReplicaDb;
impl Key for ReplicaDb { type Value = dyn Database; const NAME: &'static str = "db.replica"; }
```

`Key::NAME` appears only at the edges, where people write text: configuration and logs. The loader maps names to `TypeId`s through the keys its registered components declare. With isolation, the lookup key becomes `(TypeId, Realm)`.

## Components

A component is a type. Its value is the service it provides. What it did is undone by its fiber: `activate` hands each inverse to `cx.on_dispose`, and the orchestrator runs them when the fiber unloads.

```rust
pub trait Manifest: Sized + 'static {
    type Config: Send + 'static;  // `DeserializeOwned` too, to load it from YAML or JSON
    type Deps: Send + Sync + 'static; // one typed field per key in d
    fn deps() -> Vec<KeyId>;      // d
    fn provides() -> Vec<KeyId>;  // p
}

pub trait Component: Manifest + Send + Sync {
    fn activate(cx: Cx<Self>, cfg: Self::Config) -> impl Future<Output = Result<Self>> + Send;
}
```

```rust
#[component(config = GrepConfig, deps(tools: dyn Tools, fs: dyn Fs))]
struct GrepTool;

// generated:
// struct GrepToolDeps { pub tools: Arc<dyn Tools>, pub fs: Arc<dyn Fs> }

impl Component for GrepTool {
    async fn activate(cx: Cx<Self>, cfg: GrepConfig) -> Result<Self> {
        let GrepToolDeps { tools, fs } = cx.deps();
        cx.on_dispose(tools.register(grep_tool(fs.clone(), cfg)));
        Ok(GrepTool)
    }
}
```

- **One declaration, on the type.** The `#[component]` attribute implements `Manifest` and takes `config`, `deps`, and `provides` in any order, each optional. It reads the type's name and generics from the item it is attached to. The `impl Component` block then holds only behavior, so it stays ordinary, rustfmt-formatted Rust.
- **Dependencies are a typed struct.** `deps(name: Key, ...)` generates `{Type}Deps` with one `Arc<Key::Value>` field per entry and sets it as `Manifest::Deps`. The registry stays type-erased, because configuration decides at runtime which fiber provides each key; generated code downcasts each entry once, before `activate`, and `Cx<Self>` holds the resulting `Arc<Self::Deps>`. After that, reading a dependency is a field access, with no lookup or cast. This is the pattern of Bevy's `SystemParam` and axum's extractors: the compiler checks the declaration and the runtime only fills it in.
- **Undeclared access does not compile.** Only declared keys have a field in `{Type}Deps`, so `cx.deps()` is the one way to read a dependency, and reading anything else is a missing-field error. `#[component]` also rejects a key listed twice.
- **Dependencies are present when `activate` starts.** The orchestrator constructs `Cx<Self>` only when every declared dependency has an active provider. A `Cx` kept past its run's teardown still reads that run's providers, whose effects may already be undone; `cx.is_live()` tells the two apart.
- **Optional dependencies use inline child fibers.** A component that should activate whether or not `K` is present—and run a block of revertible effects for the lifetime of `K`'s provider without restarting itself—calls `cx.when::<K>(|cx, value| async move { ... })`. This instantiates an ordinary `When<K>` child fiber (Def 52) whose *d* is `{K}` and whose configuration is the closure, matching TypeScript Cordis's `ctx.inject(['k'], cb)`. Only the closure restarts when `K` comes, reloads, or goes, and its undo list runs before `K`'s provider tears down. For components that want to read an optional provider on demand from ordinary methods without restarting, `cx.optional::<K>()` wraps a `When<K>` fiber in an `Optional<K>` handle whose slot is populated when `K` activates and cleared before `K` tears down; dropping the last clone retires the backing fiber automatically.
- **Methods reach the context through a stored `Cx`.** `Cx` is a cheap clone, so a component keeps one as a field and calls `self.cx.deps()` or `self.cx.on::<E>()` from ordinary methods. Every clone adds to the same undo list, which runs when the fiber unloads; after that `cx.is_live()` is `false` and anything added is undone at once. Closing the list breaks the cycle when a listener captures a `Cx` clone.
- **A small proc-macro crate.** `cordis-macros` holds only the attribute. A declarative `component!(Name { ... })` would avoid `syn` but has to be told the type's name, and wrapping the struct inside it would take the struct out of rustfmt's reach.

### Effects

Each run of a fiber, from `activate` until its teardown, has one undo list, held by the orchestrator rather than by the component value. This is the paper's accumulator held by the runtime (Def 49) and TypeScript's `ctx.effect`.

```rust
async fn activate(cx: Cx<Self>, _: ()) -> Result<Self> {
    let index = Arc::new(Mutex::new(Index::load().await?));
    let flush = index.clone();
    cx.on_dispose(move || async move { flush.lock().await.flush().await }); // 1
    cx.on_dispose(cx.deps().tools.register(search_tool(index.clone())));   // 2
    cx.on_dispose(tokio::spawn(reindex_every_minute(index.clone())));      // 3
    Ok(Self { index })
}
// Teardown: stop the task (3), unregister the tool (2), then flush (1).
```

- **One method, three kinds of inverse.** `cx.on_dispose(x)` takes anything implementing `Dispose`: a `Guard` (dropped), a Tokio `JoinHandle` (aborted, then awaited until the task has stopped, so everything it owned is dropped), or an async closure (called and awaited). A type with an async close can implement `Dispose` itself.
- **Listeners and children join the same list.** `cx.on` adds its listener's guard and `cx.plugin`, `cx.provide`, `cx.when`, and `cx.optional` add the child's retirement, in the order they are made.
- **Entries that end on their own are dropped early.** A finished task, or a child disposed through its handle, leaves the list (`Dispose::is_finished`), so a long-lived run that starts a task or a child per request doesn't accumulate them.
- **Newest first, one at a time.** The list runs in reverse order of registration, the rule Rust uses for locals, and each undo finishes before the next starts. Adding each inverse right after its effect gives the right order (Theorem 16). A retired child is not waited for (O-Retire).
- **On time, whoever holds the value.** The orchestrator runs the list when the fiber unloads, after its consumers have finished their own teardown and before its own providers are released, so dependencies are still readable inside an undo. A consumer or the host that kept the component value keeps only memory; see [Leaks](#leaks).
- **Failed and cancelled activations run their list too**, async entries included, once `activate` has returned. A cancelled activation that returns an error is not marked failed.
- **A slow undo is waited for and never killed**, since the paper has no timeout; a stuck undo holds up its providers' teardown. A panicking undo is logged, and the rest still run.
- **Dropping the app without `shutdown` still undoes every run**, consumers first. Only the synchronous part of each undo runs in order then; the rest runs on the runtime, and nothing waits for it. A `Cx` holds only a weak handle to its run's list, so a listener or undo that captures its `Cx` cannot keep the run alive.
- **Added after the run, undone at once.** A `Cx` kept past its run undoes a late `on_dispose` immediately; `cx.is_live()` says which case applies.
- **External resources already follow this pattern.** `AbortOnDropHandle`, `Command::kill_on_drop`, `TempDir`, and listener sockets release their resource on drop, which covers most of the system boundary in paper §6.1. Wrap one in a `Guard`, or move it into a task, to put it on the list.
- **A guard holds a `Weak` reference to its registry**, so it never keeps its provider alive and does nothing if the registry is already gone.
- **A guard kept in a field still works, without the timing promise.** It reverts when the component value drops: on time if nobody kept a clone, late if someone did.

## Provision

The component value is the service. `#[component(provides(...))]` publishes `Arc<Self>` as `Arc<K::Value>` for each listed key. Generic unsizing is unstable, so the macro writes one coercion per key, and each coercion fails to compile if the component does not implement the trait. Publishing through `Manifest::publish` is the only way to bind a key, so a component binds no key outside *p* (Def 48).

```rust
#[component(provides(dyn Tools))]
struct ToolRegistry { tools: Arc<Mutex<Vec<String>>> }
impl Tools for ToolRegistry { fn register(&self, name: &str) -> Guard { /* ... */ } }
```

- **Pre-existing in-memory values.** `app.provide::<K>(value)`, `scope.provide::<K>(value)`, and `cx.provide::<K>(value)` publish an existing `Arc<K::Value>` directly through a built-in `Provide<K>` fiber (`d = ∅`, `p = {K}`, `Config = Arc<K::Value>`). This handles host-supplied trait objects, scoped handles in isolated realms, test doubles, and concrete foreign types (such as a database pool) that cannot implement `Component`, while keeping every binding owned by an `Active` fiber (Eq. 46): `Fiber::update` swaps the value and reloads consumers, `Fiber::dispose` drains consumers first, and `cx.provide` retires with its parent activation.
- **Versions.** Trait upcasting lets one provider serve several interface versions: with `trait ToolsV2: Tools`, the provider lists both `dyn ToolsV2` and `dyn Tools`.
- **Cardinality.** A key has one provider at a time, counted from the start of its activation until its teardown has finished; a second provider waits and takes over once the first has fully stopped. A provider that reloads, for a configuration change or a replaced dependency, keeps the key. *(Planned)* A `many` key, where adding or removing a provider does not reload consumers, which observe a live set instead. This gives load balancing and rolling updates (paper §6.2).

## Events

Events follow TypeScript Cordis: a built-in bus that every component can reach, listeners registered from any component, and the same five dispatch modes. The difference is that an event is a **type**, not a string:

```rust
pub trait Event: 'static {
    const NAME: &'static str;          // diagnostics and the named edge
    type Mode: Mode;                   // Emit, Bail, Parallel, Serial, or Waterfall
    type Args: Send + Sync + 'static;
    type Output: Send + 'static;
}

event!(pub ToolsPreExecute = "tools/pre-execute", Waterfall(ToolCall) -> ToolResult);
```

A listener registers through the component's `Cx`, and an emitter dispatches through the same bus:

```rust
// listener, in activate
cx.on::<ToolsPreExecute>().listen(|call, next| async move {
    if denied(&call) { return Flow::short_circuit(ToolResult::denied()) }
    next.run(call).await
});

// emitter
let result = cx.events().waterfall::<ToolsPreExecute>(call, |call| run_tool(call)).await;
```

| Mode | Dispatch | Listener | Result |
|---|---|---|---|
| `Emit` | Synchronous, in registration order | `Fn(&Args)` | none |
| `Bail` | Synchronous, in order until one returns `Some` | `Fn(&Args) -> Option<Output>` | first `Some` |
| `Parallel` | Awaited, all listeners concurrently | `Fn(Arc<Args>) -> impl Future<Output = ()>` | none |
| `Serial` | Awaited, in order until one returns `Some` | `Fn(Arc<Args>) -> impl Future<Output = Option<Output>>` | first `Some` |
| `Waterfall` | Awaited middleware around a default action | `Fn(Args, Next) -> impl Future<Output = Flow<Output>>` | the chain's output |

- **Typed, like TypeScript's declaration merging.** A listener with the wrong payload, a dispatch with the wrong mode, and a listener with the wrong mode's signature do not compile, so the `@mode` tag and its catalog gate are unnecessary. Event types from different crates cannot collide, and dispatch involves no serialization or downcast.
- **Each event has exactly one dispatch mode**, because the mode fixes the listener signature the event's listeners are checked against. The paper defines no dispatch modes, and TypeScript Cordis lets any event be dispatched by any method; the one-mode rule is the DeepSeek Harness convention (`@mode` plus its catalog gate), expressed as a type. When the same payload needs a second dispatch style, declare a second event type:

  ```rust
  event!(pub ToolsExecute = "tools/execute", Waterfall(ToolCall) -> ToolResult);
  event!(pub ToolsExecuted = "tools/executed", Emit(ToolCall));
  ```

- **`on::<E>()` returns a registrar** whose `listen` signature depends on the event's mode. Putting the signature on a method with a direct `Fn` bound lets the compiler infer closure argument types.
- **Registrations are effects.** `cx.on` adds its guard to the fiber run's undo list, so listeners are removed when the fiber unloads, and when its activation is cancelled or fails. Host code outside a component uses `app.events().on::<E>().listen(...)`, which returns the `Guard`.
- **Payloads move instead of being shared mutably.** A waterfall passes `Args` by value down the chain; each listener may change it before calling `next.run(args)`. Parallel and serial listeners share an `Arc<Args>`.
- **A waterfall listener returns `Flow<Output>`**, which only `next.run()` or an explicit `Flow::short_circuit` can produce, so an accidental short circuit does not compile. `Flow::map` post-processes the downstream result.
- **TODO: listener order.** Listeners run in registration order, and registration happens during activation, so components that activate concurrently register in an unspecified order, and a reloaded component moves to the end. TypeScript Cordis has the same behaviour and offers `prepend`; the harness uses it where position matters. Planned: an explicit priority, with ties broken by the fiber's row position, so the order is deterministic and survives reloads.
- **Dispatch uses a snapshot** of the listener list. A registration or removal during dispatch applies to the next dispatch.
- **Tracing preserves the emitter's span.** Every dispatch runs listeners on the emitter's task, so the caller's active `tracing::Span` (such as an agent turn or tool call) flows directly into every listener and default action. At `debug` level (`target: "cordis::events"`), dispatch adds `cordis.event` (`event`, `mode`) and per-listener `cordis.listener` (`event`, `component`) spans—nested along a `Waterfall` chain—so middleware latency and short-circuits are visible in OpenTelemetry without cluttering `info`-level traces.
- **Emitters and listeners stay loosely coupled**, as in TypeScript. A listener that should run only while a particular service is active declares that service in `deps`, and then unloads with it.
- **The named edge (planned).** `Event::NAME` plus serde payloads will let WASM components, out-of-process plugins, and wildcard observers use events by name, with payloads validated where they enter. Events whose payloads hold live objects, such as an `Agent`, stay in-process.

## Isolation and interception

Both adjust how keys resolve for part of the fiber tree without touching the shared table, so both are **derived contexts** (Def 23): `cx.isolate` and `cx.intercept` return a `Scope`, a new context that leaves the `Cx` it came from as it was. Dropping a scope has nothing to revert. Fibers instantiated through it, with `scope.plugin::<C>(config)`, `scope.provide::<K>(value)`, `scope.when::<K>(...)`, or `scope.optional::<K>()`, run under it, and their own `Cx`, and so their children, inherit it. `App` offers the same methods for root fibers.

```rust
// A reviewer runs its own tool registry; the agent inside sees it, nothing outside does.
let sub = cx.isolate::<dyn Tools>();
sub.plugin::<ToolRegistry>(())?;
sub.plugin::<AgentLoop>(AgentConfig { role: "reviewer".into() })?;

// A sandboxed agent receives a read-only file system without being changed.
cx.intercept::<dyn Fs>(|fs| Arc::new(ReadOnly(fs)))
    .plugin::<AgentLoop>(config)?;
```

### Realms

- **The table is keyed by key and realm.** A context carries the paper's realm table ρ: the `Realm` of each isolated key, every other key resolving in the shared realm. A fiber depends on and provides each key `k` at `(k, ρ(k))`. This is §4.4's reading of isolation as the same calculus over pairs: one provider per key *per realm*, and a consumer sees only the provider in its own realm.
- **Realms are fixed when a fiber is inserted**, again following §4.4: a fiber whose realms change is a different fiber. The loader rebuilds a row whose `isolate` changes.
- **Three kinds of realm.** `isolate::<K>()` makes a fresh one, private to the scope's subtree. `Realm::named("tenant-a")` is shared by every scope that names it, from anywhere in the tree. `Realm::shared()` undoes an inherited isolation, which matches Def 25's "a key already isolated is reassigned rather than refused".
- **A realm holds several keys, never one binding for two.** In TypeScript Cordis two keys isolated to the same symbol share a store slot. Here a binding is typed by its key, so `(dyn Tools, r)` and `(dyn Fs, r)` are separate slots; a named realm works as a tenant namespace instead.
- **Configuration** names realms per key: `isolate: { tools: sandbox }` places the row's `dyn Tools` in the realm `sandbox`, shared with every row naming it. The loader checks providers within each realm, and warns about a row whose realm has none. TypeScript's local realms (`isolate: { tools: true }`) are private to an entry and its group; this loader has no groups yet, so it accepts names only.

### Interception

- **A closure that remaps the value.** `cx.intercept::<K>(remap)` takes `Fn(Arc<K::Value>) -> Arc<K::Value>`. A consumer instantiated under the scope receives `remap(provider)` in its `cx.deps()` instead of the provider. Usually the closure wraps the provider in a type that implements the same trait and forwards to it (`|fs| Arc::new(ReadOnly(fs))`). Whoever intercepts writes that wrapper; the provider's author needs to know nothing about interception, and any key can be intercepted. If a trait already has a method that returns a view, the closure can call it instead. The cost of a wrapper is forwarding every method of the trait.
- **The shared provider is untouched.** Consumers hold the provider through `Arc`, which only hands out `&self`, so the closure cannot change it in place. It returns a new value, usually a wrapper that delegates to the provider, and only consumers under the scope see that value. Everyone else, including host code calling `app.get::<K>()`, still sees the provider itself.
- **Nested intercepts apply outermost first.** `scope.intercept::<K>(a).intercept::<K>(b)` hands consumers `b(a(provider))`, and a fiber's children inherit its intercepts, so an enclosing component's constraint is applied before the one a nested component adds.
- **Fixed per activation.** The closure runs once each time a consumer activates, and its result is stored in that consumer's `Deps`. TypeScript Cordis reads interception metadata at every call through its context proxy, so changing it needs no restart; here a consumer must restart to see a different remap. Interception does not affect the orchestrator's rules: it changes what a consumer receives, not which fiber provides the key (§4.4).
- **Why a closure and not metadata.** The paper binds each key to a function from metadata to value (Def 26), and TypeScript passes metadata that each service reads. In Rust the remap itself is the natural unit: it is typed by the key, needs no merge rules or per-key metadata type, and leaves the provider in charge of what views it offers through its trait.

## Configuration

YAML composes the application from the components linked into the binary:

```yaml
plugins:
  - id: prompt
    use: system-prompt            # registered component name
  - id: tools
    use: tool-registry
  - id: grep
    use: grep-tool
    config: { max_matches: 200 }
```

- **`use` names a registered component.** Native components are registered by name. *(Planned)* WASM and out-of-process components name a file or endpoint.
- **Configuration is validated at load** by deserializing into the component's `Config` type.
- **The loader checks the whole tree before activating anything.** Unknown components and invalid configuration are load errors, and nothing is applied.
- **Missing providers, duplicate providers, and dependency cycles are warnings.** The rows are mounted anyway and wait, as any fiber waits for a provider that isn't there yet or a key held by another provider. Disabling a provider row is an ordinary change: its consumers deactivate. After reconciling the tree, the loader checks dependencies and provisions against every slot declared as provided by a non-retired fiber on the app, active or not (so host-seeded fibers inserted with `app.provide` or `app.plugin` satisfy dependencies without false missing-provider warnings, and also trigger a duplicate-provider warning if a YAML row declares the same slot); a missing-provider warning says only that no non-retired fiber currently declares the key in that realm (a child fiber spawned later during activation may not exist yet when the check runs).
- **Reapplying a tree reconciles it against what is running.** Removed rows retire their fibers, rows whose fiber's configuration differs reload it, and rows without a live fiber insert one. The loader asks the app for each fiber's state rather than trusting the trees it applied before, so a fiber the host removed is mounted again and a host `update` is reverted to the row's configuration.
- **Profiles and overlays** remain layers of plain data merged by row id before the loader sees the tree.
- **Optional static composition** *(planned)*. A `compose!` macro can fix a whole application in Rust code, making missing providers and cycles compile errors. A build script can apply the same check to shipped profiles while users still layer patches at runtime.

## Reactive lifecycle

The orchestrator is one task that owns every fiber. It decides *when* a component runs; the component's types already fixed *what* it receives.

### Fiber states

```rust
enum State {
    Inactive,
    Loading { token: u64, cancel: CancellationToken }, // activate() is running; it always runs to its end
    Active { inst: Box<dyn Instance> },                 // its provisions are in the table
    Leaving { inst: Box<dyn Instance> },                // out of the table; waiting until no longer relied upon
    Deactivating,                                       // the undo list is running
    Failed { view: View, error: String },
}
```

Each fiber also records its **committed view**: the provider of each dependency key that it activated against. Its **target view** is computed from the table: the current provider of each dependency key, or none if a key has no active provider. A view names a provider by its fiber *and* the activation that published the key. The paper reinserts a revised fiber as a new fiber (§4.4); here a fiber keeps its id when its configuration changes, so the activation is what tells the two apart. So a replaced provider, and a provider that reloaded or restarted after a failure, changes the view even when the new value looks the same. Retrying a failed consumer when its view changes is this port's choice: in the paper a failed fiber stays failed until it is itself revised.

### Rules

Commands and task completions arrive on one queue, in the order they were sent, so a child an activation instantiates is inserted before that activation's completion is handled. After each one, the orchestrator settles each affected fiber until nothing changes:

| Fiber is | Condition | Action | Paper rule |
|---|---|---|---|
| `Inactive` | target view exists | spawn `activate` | L-Begin |
| `Loading` | target differs from committed | signal `cx.cancelled()`; once `activate` returns, run its undo list | L-Divert |
| `Loading` completes | target still matches | publish provisions to the table, become `Active`, mark dependents | L-Finish |
| `Active` | target differs from committed | remove provisions from the table, become `Leaving`, mark dependents | L-Leave |
| `Leaving` | no committed view names this fiber | run its undo list, then release its own providers | L-Unload |

- **Only active fibers are in the table.** A provider value does not exist until `activate` returns it, so dependents can never see a half-built provider.
- **Dependents are found through a reverse index** from each key to the fibers that depend on it.
- **Configuration changes** bump a per-fiber epoch that is part of the committed view, so an update reloads the fiber through the same rules.
- **A panic or error in `activate`** moves only that fiber to `Failed`. It retries when its target view or configuration changes.
- **Tracing lifecycle transitions.** Each activation and teardown runs inside a bounded `info` span (`cordis.activate` / `cordis.deactivate`, `target: "cordis::lifecycle"`, carrying `fiber`, `component`, and `row` when mounted by `Loader`). By default these are root spans linked via `follows_from` (OpenTelemetry span links) to the `Span::current()` that sent the `insert`/`update`/`remove`/`shutdown` command—the cause span is dropped as soon as the orchestrator finishes settling the command so long-lived fibers never pin short-lived spans open. A step that waits on another fiber (a consumer activating once its provider is up, or a provider unloading once its consumers are down) instead `follows_from` the span of the step that unblocked it, which each activation and teardown hands back with its completion, so following the links from any lifecycle span reaches the triggering command at any depth. For bounded subtrees that belong inside a request or agent-turn trace, `app.in_span(span)` / `cx.in_span(span)` / `scope.in_span(span)` attaches an explicit parent span inherited by descendants (and `in_span(tracing::Span::none())` detaches).

### Guarantees

These hold for every order in which commands and task completions arrive. `tests/invariants.rs` checks them, in the shared realm, under random inserts, updates and removals, with activations and undos that take random turns, and without waiting for one change to settle before the next.

1. **One provider per key and realm**, counted from the start of its activation until its last undo has finished (Def 50).
2. **Consumers before providers.** A provider starts undoing only after every run that read it has finished undoing (Theorem 70).
3. **Every effect is undone with its run**, before the run's last undo finishes (Corollary 69).
4. **The app settles** (Theorem 73), and then every fiber is in the state its providers allow: active when it can run, failed only when it fails against them, inactive only when a provider is missing or another fiber holds its key.

### Cascade

`G` depends on `dyn Tools`, provided by `T`; `T` depends on `dyn Prompt`, provided by `P`.

```text
P active   → publish dyn Prompt → mark T
T active   → publish dyn Tools  → mark G
G active

remove P   → P leaves: dyn Prompt out of the table → mark T
T leaves   → dyn Tools out of the table          → mark G
G leaves   → nothing relies on G → G deactivates → release T
T deactivates → release P
P deactivates
```

Activation runs in dependency order, and independent branches activate concurrently. Teardown order is never computed by sorting. It emerges from the "relied upon" guard, which keeps each provider in place until its consumers finish their own teardown (Theorem 70).

### Fiber tree

A component instantiates a child fiber with `cx.plugin::<C>(config)` (or a `Provide<K>` / `When<K>` child fiber with `cx.provide::<K>` / `cx.when::<K>` / `cx.optional::<K>()`), from `activate` or from any method of a value that keeps its `Cx`. The child is an effect of the parent's current activation:

- **The orchestrator owns the link.** Each fiber records the activation it was instantiated under (`parent: Option<Owner>`, an id plus the activation token). The parent's `Cx` carries a weak sender to the orchestrator, so a kept `Cx` never keeps the orchestrator alive.
- **Retirement follows the parent's activation.** The child is an entry in the parent's undo list, so it is retired in its place when that list runs: when the activation is cancelled, fails, or unloads. Once the list has run, the orchestrator retires any child still left. A reload is an unload and a fresh activation, so a reloaded parent gets fresh children.
- **The parent does not wait.** As in the paper's O-Retire, retirement is unconditional, and a parent may finish unloading while a child is still unloading (§4.2.1). Children do not count toward the parent's "relied upon" guard.
- **A child is an ordinary fiber otherwise.** It activates when its own dependencies have providers and reloads when they change. Its configuration is the component's own `C::Config` value, passed in memory and cloned for each activation, so it can hold channels or `Arc<dyn Trait>` and needs no serde; only rows loaded from YAML or JSON (`Catalog::register`, `App::insert`) require `DeserializeOwned`. `plugin` returns a typed `Fiber<C>` handle with `status`, `update` (which takes `C::Config`, so a wrong type does not compile), and `dispose`, so a parent can retire a child early, such as an agent that finished its task. Like a TS fiber, `Fiber<C>` is a view: dropping it changes nothing. (`Optional<K>`, by contrast, owns its `When<K>` watcher handle and retires it automatically when the last clone drops.) `App::parent` reports the link.
- **Instantiating does not wait.** `plugin`, `provide`, `when`, and `optional` (and `App::insert`) pick the new fiber's id themselves, send the insert to the orchestrator, and return the handle at once, so an ordinary method can instantiate a child without `.await`. The child activates once the orchestrator handles the insert.
- **Waiting for a child.** `fiber.ready().await` waits until the fiber has stopped changing, like awaiting a fiber in TypeScript Cordis: it returns `Active`, or `Inactive` when it waits for a provider, and an error if its activation failed. It also waits for an inactive fiber that is about to start: every dependency it is missing has a provider that is itself starting up, at any depth, and every key it provides that another fiber holds is held by one that is itself starting or stopping. It does not wait when anything keeps the fiber inactive for good (a dependency nobody instantiated, a competitor that stays active), nor for an ancestor still in its `activate`, which may be the one awaiting `ready`; so it cannot hang on those. The orchestrator keeps the waiting calls and answers each one after it has settled the fibers for a message; there is no timer.
- **Late requests are refused.** A fiber that is leaving or whose activation has ended gets an error from `plugin`, `provide`, `when`, or `optional`; in the paper's `Unloading` state a fiber performs no more effects. The call checks this itself, from the run's undo list and a flag the orchestrator clears when the fiber starts leaving or the activation ends. The orchestrator checks again when the insert arrives, so if the activation ends while the insert is on its way, the child is dropped before it can activate, and the retirement the call put on the parent's undo list finds nothing to retire. An insert sent during `activate` reaches the orchestrator before that activation's completion, on the same queue, so it is never mistaken for a late one.

### Leaks

The orchestrator holds each instance as an `Arc<Self>` and publishes clones of it. Teardown never needs the value back: the orchestrator runs the undo list and drops its own clone. A consumer or the host that kept a clone past teardown keeps a value whose effects are already undone. Calls on it still run, so a component that keeps its `Cx` can check `cx.is_live()`; `Drop` runs when the last clone is released.

## Execution tiers

Only the native tier exists; the other two are *(planned)*.

| Tier | Code | Reload | Use |
|---|---|---|---|
| Native | Compiled into the binary | Configuration reconciliation | Core services |
| WASM components | `wasmtime` + WIT | Dropping the instance retracts its code | Third-party and generated components |
| Out of process | JSON-RPC broker (paper §6.2) | Process restart | Components in other languages |

A WIT world is the paper's component triple: imports are *d*, exports are *p*, and the instance is *e*. A WASM component can reach only its imports, which supplies the sandboxing of paper §6.3.

```wit
package dsh:tool-grep@0.1.0;
world plugin {
  import dsh:fs/read@0.1.0;          // d
  export dsh:tools/tool@0.1.0;       // p
}
```

## Agent harness on top *(planned)*

The harness is planned as a set of crates, each a service trait plus components that provide it. `examples/harness.rs` sketches it in one file.

| Crate | Depends on | Provides |
|---|---|---|
| `dsh-session` | — | `dyn Sessions` |
| `dsh-llm` | `many dyn LlmAdapter` | `dyn Llm` |
| `dsh-tools` | `dyn SystemPrompt` | `dyn Tools` |
| `dsh-agent-loop` | `dyn Llm`, `dyn Tools`, `dyn Sessions` | `dyn Agents` |

- **Interception points** (`agent/pre-step`, `agent/request`, `tools/*`, `agent/turn-stopping`, `session/event`) are event types declared by the crate that dispatches them.
- **Presets and subagents** are realms that override `dyn Tools` or `dyn Fs` for one agent. Realms isolate keys only: the event bus is shared by every fiber, so a realm alone is not yet a sandbox.
- **Self-modification** compiles a generated component to `wasm32-wasip2` and mounts it as a fiber.
- **Model-visible means logged.** Only the session crate can construct `Logged<T>`, and the request builder accepts only `Logged` values.
- **Session events** are serde types registered with a decoder table. A log with an unknown event type that is not marked ignorable is refused. Format migrations are an `impl From<V1> for V2` chain.
- **Tools** derive their JSON Schema from the argument type (`schemars`) and their description from the doc comment.

## Trade-offs

| Gains | Costs |
|---|---|
| Effects are undone by the fiber, asynchronously and on time | Undo order is registration order, which the author gets right by adding each inverse after its effect; a value kept past teardown still answers calls |
| `activate` is never stopped between an effect and its inverse | An `activate` that waits long must also wait on `cx.cancelled()`; one that never returns holds its fiber and its providers |
| Undeclared access and invalid provisions are compile errors | Macro-heavy; an undeclared read surfaces as a missing field on the generated `{Type}Deps` |
| Event payloads and modes are checked at compile time | Async listeners take owned or `Arc` arguments, not borrowed ones |
| Lifecycle transitions are serialized by one owner | No native code replacement; new code arrives through WASM or another process |
| Versioned, collision-free keys | Width compatibility is limited to what supertraits declare |
