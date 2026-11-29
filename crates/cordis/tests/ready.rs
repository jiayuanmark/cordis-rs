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
