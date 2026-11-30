//! `Fiber::ready`: waiting until a fiber has stopped changing.

use std::sync::Arc;
use std::time::Duration;

use cordis::{App, Component, Cx, Result, Status, component, key};
use tokio::sync::Notify;

pub trait Tools: Send + Sync {}
key!(dyn Tools = "tools");

struct StaticTools;
impl Tools for StaticTools {}

/// Depends on `dyn Tools`.
#[component(deps(tools: dyn Tools))]
struct Agent;

impl Component for Agent {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(Agent)
    }
}

/// Activates once its gate is opened.
#[component(config = Arc<Notify>)]
struct Slow;

impl Component for Slow {
    async fn activate(_: Cx<Self>, gate: Arc<Notify>) -> Result<Self> {
        gate.notified().await;
        Ok(Slow)
    }
}

#[component]
struct Broken;

impl Component for Broken {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Err("no config file".into())
    }
}

#[tokio::test]
async fn a_fiber_whose_dependencies_are_present_is_ready_when_active() {
    let app = App::new();
    app.provide::<dyn Tools>(Arc::new(StaticTools)).unwrap();
    let agent = app.plugin::<Agent>(()).unwrap();
    assert_eq!(agent.ready().await.unwrap(), Status::Active);
}

#[tokio::test]
async fn a_fiber_missing_a_provider_is_ready_at_once_as_inactive() {
    let app = App::new();
    let agent = app.plugin::<Agent>(()).unwrap();
    assert_eq!(agent.ready().await.unwrap(), Status::Inactive);

    // Once the provider appears, the fiber changes again and is waited for.
    app.provide::<dyn Tools>(Arc::new(StaticTools)).unwrap();
    assert_eq!(agent.ready().await.unwrap(), Status::Active);
}

#[tokio::test]
async fn ready_waits_for_a_slow_activation() {
    let app = App::new();
    let gate = Arc::new(Notify::new());
    let slow = app.plugin::<Slow>(gate.clone()).unwrap();

    let waiting = tokio::spawn({
        let slow = slow.clone();
        async move { slow.ready().await.unwrap() }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!waiting.is_finished());
    assert_eq!(slow.status().await, Some(Status::Loading));

    gate.notify_one();
    assert_eq!(waiting.await.unwrap(), Status::Active);
}

#[tokio::test]
async fn a_failed_activation_is_an_error() {
    let app = App::new();
    let broken = app.plugin::<Broken>(()).unwrap();
    let error = broken.ready().await.unwrap_err().to_string();
    assert!(error.contains("no config file"), "{error}");
}

#[tokio::test]
async fn a_disposed_fiber_is_an_error() {
    let app = App::new();
    let agent = app.plugin::<Agent>(()).unwrap();
    agent.dispose();
    assert!(agent.ready().await.is_err());
}

#[tokio::test]
async fn ready_after_the_app_stops_is_an_error() {
    let app = App::new();
    let agent = app.plugin::<Agent>(()).unwrap();
    drop(app);
    assert!(agent.ready().await.is_err());
}

/// Waits inside `activate` for children of every kind, including a `When<dyn Trait>` child,
/// whose future must still be `Send`.
#[component]
struct Parent;

impl Component for Parent {
    async fn activate(cx: Cx<Self>, _: ()) -> Result<Self> {
        let sub = cx.isolate::<dyn Tools>();
        let tools = sub.provide::<dyn Tools>(Arc::new(StaticTools))?;
        assert_eq!(tools.ready().await?, Status::Active);
        let agent = sub.plugin::<Agent>(())?;
        assert_eq!(agent.ready().await?, Status::Active);
        let hook = sub.when::<dyn Tools>(|_, _| async { Ok(()) })?;
        assert_eq!(hook.ready().await?, Status::Active);
        Ok(Parent)
    }
}

#[tokio::test]
async fn children_can_be_awaited_inside_activate() {
    let app = App::new();
    let parent = app.plugin::<Parent>(()).unwrap();
    // `ready` is `Send`, so it can run in a spawned task.
    let status = tokio::spawn(async move { parent.ready().await.unwrap() }).await.unwrap();
    assert_eq!(status, Status::Active);
}

/// Provides `dyn Tools` once its gate is opened.
#[component(config = Arc<Notify>, provides(dyn Tools))]
struct SlowTools;

impl Tools for SlowTools {}

impl Component for SlowTools {
    async fn activate(_: Cx<Self>, gate: Arc<Notify>) -> Result<Self> {
        gate.notified().await;
        Ok(SlowTools)
    }
}

pub trait Planner: Send + Sync {}
key!(dyn Planner = "planner");

/// Provides `dyn Planner`, depending on `dyn Tools`.
#[component(deps(tools: dyn Tools), provides(dyn Planner))]
struct ToolPlanner;

impl Planner for ToolPlanner {}

impl Component for ToolPlanner {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(ToolPlanner)
    }
}

#[component(deps(planner: dyn Planner))]
struct Runner;

impl Component for Runner {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(Runner)
    }
}

#[tokio::test]
async fn ready_waits_while_a_provider_it_needs_is_still_starting() {
    let app = App::new();
    let gate = Arc::new(Notify::new());
    app.plugin::<SlowTools>(gate.clone()).unwrap();
    // `Runner` needs `ToolPlanner`, which needs `SlowTools`, which is loading: two levels up.
    app.plugin::<ToolPlanner>(()).unwrap();
    let runner = app.plugin::<Runner>(()).unwrap();

    let waiting = tokio::spawn({
        let runner = runner.clone();
        async move { runner.ready().await.unwrap() }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!waiting.is_finished(), "returned while its provider chain was still starting");
    assert_eq!(runner.status().await, Some(Status::Inactive));

    gate.notify_one();
    assert_eq!(waiting.await.unwrap(), Status::Active);
}

#[tokio::test]
async fn a_provider_withdrawn_while_starting_leaves_its_consumer_ready_as_inactive() {
    let app = App::new();
    let gate = Arc::new(Notify::new());
    let tools = app.plugin::<SlowTools>(gate.clone()).unwrap();
    let agent = app.plugin::<Agent>(()).unwrap();
    tools.dispose();
    gate.notify_one();
    assert_eq!(agent.ready().await.unwrap(), Status::Inactive);
}

/// Fails a test that would otherwise hang.
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), future).await.expect("`ready` hung")
}

/// Provides `dyn Tools`, and inside `activate` waits for a child that needs `dyn Tools`: the key
/// is published only once `activate` returns.
#[component(provides(dyn Tools))]
struct Server;

impl Tools for Server {}

impl Component for Server {
    async fn activate(cx: Cx<Self>, _: ()) -> Result<Self> {
        let agent = cx.plugin::<Agent>(())?;
        assert_eq!(agent.ready().await?, Status::Inactive);
        Ok(Server)
    }
}

#[tokio::test]
async fn a_child_waiting_on_its_loading_parent_is_ready_as_inactive() {
    let app = App::new();
    let server = app.plugin::<Server>(()).unwrap();
    assert_eq!(within(server.ready()).await.unwrap(), Status::Active);
}

pub trait Metrics: Send + Sync {}
key!(dyn Metrics = "metrics");

#[component(deps(tools: dyn Tools, metrics: dyn Metrics))]
struct Worker;

impl Component for Worker {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(Worker)
    }
}

#[tokio::test]
async fn a_dependency_nobody_provides_is_not_outwaited_by_a_loading_one() {
    let app = App::new();
    let gate = Arc::new(Notify::new());
    let tools = app.plugin::<SlowTools>(gate.clone()).unwrap();
    // `dyn Metrics` has no provider, so `Worker` cannot start whatever `SlowTools` does.
    let worker = app.plugin::<Worker>(()).unwrap();
    assert_eq!(within(worker.ready()).await.unwrap(), Status::Inactive);
    assert_eq!(tools.status().await, Some(Status::Loading));
    gate.notify_one();
}

pub trait Output: Send + Sync {}
key!(dyn Output = "output");

#[component(provides(dyn Output))]
struct FirstOutput;

impl Output for FirstOutput {}

impl Component for FirstOutput {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(FirstOutput)
    }
}

/// Competes with `FirstOutput` for `dyn Output`, and needs `dyn Tools`.
#[component(deps(tools: dyn Tools), provides(dyn Output))]
struct SecondOutput;

impl Output for SecondOutput {}

impl Component for SecondOutput {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(SecondOutput)
    }
}

#[tokio::test]
async fn an_active_competitor_is_not_outwaited_by_a_loading_dependency() {
    let app = App::new();
    let first = app.plugin::<FirstOutput>(()).unwrap();
    assert_eq!(first.ready().await.unwrap(), Status::Active);
    let gate = Arc::new(Notify::new());
    let tools = app.plugin::<SlowTools>(gate.clone()).unwrap();
    // `FirstOutput` holds `dyn Output` and stays, so `SecondOutput` cannot start either way.
    let second = app.plugin::<SecondOutput>(()).unwrap();
    assert_eq!(within(second.ready()).await.unwrap(), Status::Inactive);
    assert_eq!(tools.status().await, Some(Status::Loading));
    gate.notify_one();
}

pub trait Index: Send + Sync {}
key!(dyn Index = "index");

#[component(deps(tools: dyn Tools), provides(dyn Index))]
struct ToolIndex;

impl Index for ToolIndex {}

impl Component for ToolIndex {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(ToolIndex)
    }
}

#[component(deps(planner: dyn Planner, index: dyn Index))]
struct Diamond;

impl Component for Diamond {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(Diamond)
    }
}

#[tokio::test]
async fn ready_waits_on_a_loading_provider_shared_by_two_dependencies() {
    let app = App::new();
    let gate = Arc::new(Notify::new());
    app.plugin::<SlowTools>(gate.clone()).unwrap();
    // `Diamond` needs `ToolPlanner` and `ToolIndex`, which both need the loading `SlowTools`.
    app.plugin::<ToolPlanner>(()).unwrap();
    app.plugin::<ToolIndex>(()).unwrap();
    let diamond = app.plugin::<Diamond>(()).unwrap();

    let waiting = tokio::spawn({
        let diamond = diamond.clone();
        async move { diamond.ready().await.unwrap() }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!waiting.is_finished(), "returned while both its providers were waiting on a loading one");

    gate.notify_one();
    assert_eq!(within(waiting).await.unwrap(), Status::Active);
}

pub trait First: Send + Sync {}
key!(dyn First = "first");
pub trait Second: Send + Sync {}
key!(dyn Second = "second");
pub trait Third: Send + Sync {}
key!(dyn Third = "third");

/// Needs `dyn Tools`, provides `dyn First`.
#[component(deps(tools: dyn Tools), provides(dyn First))]
struct NeedsTools;

impl First for NeedsTools {}

impl Component for NeedsTools {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(NeedsTools)
    }
}

/// Needs `dyn First`, provides `dyn Second`.
#[component(deps(first: dyn First), provides(dyn Second))]
struct NeedsFirst;

impl Second for NeedsFirst {}

impl Component for NeedsFirst {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(NeedsFirst)
    }
}

/// Needs `dyn Second`, provides `dyn Third`.
#[component(deps(second: dyn Second), provides(dyn Third))]
struct NeedsSecond;

impl Third for NeedsSecond {}

impl Component for NeedsSecond {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(NeedsSecond)
    }
}

/// Needs `dyn Third`, and offers a second way to provide `dyn Tools`, which closes a cycle.
#[component(deps(third: dyn Third), provides(dyn Tools))]
struct CycleTools;

impl Tools for CycleTools {}

impl Component for CycleTools {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(CycleTools)
    }
}

#[component(deps(second: dyn Second, third: dyn Third))]
struct AfterCycle;

impl Component for AfterCycle {
    async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
        Ok(AfterCycle)
    }
}

#[tokio::test]
async fn a_dependency_cycle_does_not_hide_a_loading_provider() {
    let app = App::new();
    // `CycleTools` is registered before `SlowTools`, so it is the first provider of `dyn Tools`
    // looked at. It sits on the cycle Tools -> First -> Second -> Third -> Tools, which on its own
    // never starts; `SlowTools` is the way out of it.
    app.plugin::<CycleTools>(()).unwrap();
    let gate = Arc::new(Notify::new());
    app.plugin::<SlowTools>(gate.clone()).unwrap();
    app.plugin::<NeedsTools>(()).unwrap();
    app.plugin::<NeedsFirst>(()).unwrap();
    app.plugin::<NeedsSecond>(()).unwrap();
    let target = app.plugin::<AfterCycle>(()).unwrap();

    let waiting = tokio::spawn({
        let target = target.clone();
        async move { target.ready().await.unwrap() }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!waiting.is_finished(), "returned while every dependency was waiting on a loading provider");

    gate.notify_one();
    assert_eq!(within(waiting).await.unwrap(), Status::Active);
}
