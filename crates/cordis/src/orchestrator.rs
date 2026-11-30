//! The orchestrator: one task that owns every fiber and applies lifecycle transitions.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use futures::FutureExt;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedSender, WeakUnboundedSender};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span};

use crate::dispose::{Undo, UndoHandle, panic_message};
use crate::erased::{Config, Factory, Instance};
use crate::realm::{Env, Slot};
use crate::{Component, Dispose, Erased, Events, Key, KeyId, Optional, Provide, Realm, Scope, When, WhenAction};

/// Identity of a fiber: one configured instance of a component.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FiberId(u64);

impl FiberId {
    /// Hands out ids in insertion order, so iterating fibers by id visits them as inserted.
    fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

impl fmt::Debug for FiberId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FiberId({})", self.0)
    }
}

/// Values by fiber id, in insertion order.
struct IdMap<V>(BTreeMap<FiberId, V>);

impl<V> Default for IdMap<V> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<V> IdMap<V> {
    fn insert(&mut self, id: FiberId, value: V) {
        self.0.insert(id, value);
    }
    fn get(&self, id: FiberId) -> Option<&V> {
        self.0.get(&id)
    }
    fn get_mut(&mut self, id: FiberId) -> Option<&mut V> {
        self.0.get_mut(&id)
    }
    fn contains_key(&self, id: FiberId) -> bool {
        self.0.contains_key(&id)
    }
    fn remove(&mut self, id: FiberId) -> Option<V> {
        self.0.remove(&id)
    }
    fn keys(&self) -> impl Iterator<Item = FiberId> + '_ {
        self.0.keys().copied()
    }
    fn values(&self) -> impl Iterator<Item = &V> {
        self.0.values()
    }
    fn iter(&self) -> impl Iterator<Item = (FiberId, &V)> {
        self.0.iter().map(|(id, v)| (*id, v))
    }
    fn iter_mut(&mut self) -> impl Iterator<Item = (FiberId, &mut V)> {
        self.0.iter_mut().map(|(id, v)| (*id, v))
    }
}

impl<V> std::ops::Index<FiberId> for IdMap<V> {
    type Output = V;
    fn index(&self, id: FiberId) -> &V {
        &self.0[&id]
    }
}

impl<V> std::ops::IndexMut<FiberId> for IdMap<V> {
    fn index_mut(&mut self, id: FiberId) -> &mut V {
        self.0.get_mut(&id).expect("no fiber with this id")
    }
}

/// Lifecycle state of a fiber.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    /// Not running; waiting for its dependencies or for an exclusively provided key to free up.
    Inactive,
    /// `activate` is running.
    Loading,
    /// Running; its provisions are visible to consumers.
    Active,
    /// Its provisions are withdrawn; waiting for its consumers to finish their teardown.
    Leaving,
    /// Its undo list is running.
    Deactivating,
    /// `activate` returned an error or panicked. Retried when the fiber's dependencies or
    /// configuration change.
    Failed(String),
}

/// Handle to a running orchestrator.
///
/// Clones share one orchestrator. The orchestrator stops when every handle is dropped; call
/// [`shutdown`](App::shutdown) first to run every component's teardown in dependency order and
/// wait for it. Without it, each run's undo list is still undone, consumers first, but only the
/// synchronous part of each undo runs in order; the rest runs on the runtime and nothing waits
/// for it.
#[derive(Clone)]
pub struct App {
    commands: mpsc::UnboundedSender<Command>,
    events: Events,
}

impl App {
    /// Starts an orchestrator on the current Tokio runtime.
    ///
    /// # Panics
    ///
    /// Panics when called outside a Tokio runtime.
    pub fn new() -> Self {
        let (commands, command_rx) = mpsc::unbounded_channel();
        let events = Events::default();
        let orchestrator = Orchestrator::new(commands.downgrade(), events.clone());
        tokio::spawn(orchestrator.run(command_rx));
        Self { commands, events }
    }

    /// Returns the event bus shared by every component of this app.
    pub fn events(&self) -> &Events {
        &self.events
    }

    /// Inserts a fiber of component `C` with a JSON `config`.
    ///
    /// # Returns
    ///
    /// The new fiber's id. The fiber activates once its dependencies are available. For components
    /// whose configuration does not implement `Deserialize`, use [`plugin`](App::plugin).
    pub fn insert<C>(&self, config: Value) -> FiberId
    where
        C: Component,
        C::Config: DeserializeOwned,
    {
        self.insert_factory(Arc::new(Factory::of::<C>()), config, Env::default(), None)
    }

    /// Instantiates a root fiber of component `C` with a typed `config`, passed in memory without
    /// serialization. See [`Scope::plugin`].
    ///
    /// # Errors
    ///
    /// Returns an error when the app has stopped.
    pub fn plugin<C>(&self, config: C::Config) -> crate::Result<Fiber<C>>
    where
        C: Component,
        C::Config: Clone + Sync,
    {
        self.scope().plugin::<C>(config)
    }

    /// Instantiates a root [`Provide<K>`] fiber that publishes an existing `value` under key `K`
    /// in the shared realm.
    ///
    /// Use this to supply host-created resources, trait objects, foreign types, or test doubles
    /// without defining a wrapper [`Component`]. The returned [`Fiber`] can swap the value with
    /// [`Fiber::update`] (reloading consumers against the new value) or withdraw it with
    /// [`Fiber::dispose`]. To provide `K` in another realm, call [`Scope::provide`] on
    /// [`isolate_in`](App::isolate_in). See [`Cx::provide`](crate::Cx::provide).
    ///
    /// # Errors
    ///
    /// Returns an error when the app has stopped.
    pub fn provide<K: Key + ?Sized>(&self, value: Arc<K::Value>) -> crate::Result<Fiber<Provide<K>>> {
        self.scope().provide::<K>(value)
    }

    pub(crate) fn insert_factory(
        &self,
        factory: Arc<Factory>,
        config: Value,
        env: Env,
        row: Option<Arc<str>>,
    ) -> FiberId {
        let id = FiberId::next();
        let cause = Span::current();
        self.send(Command::Insert { id, factory, config: Config::Json(config), env, row, parent: None, cause });
        id
    }

    /// Returns a scope where `K` resolves in a fresh realm, for inserting root fibers that
    /// share a private provider of `K`. See [`Scope::isolate`].
    pub fn isolate<K: Key + ?Sized>(&self) -> Scope {
        self.scope().isolate::<K>()
    }

    /// Returns a scope where `K` resolves in `realm`. See [`Scope::isolate_in`].
    pub fn isolate_in<K: Key + ?Sized>(&self, realm: &Realm) -> Scope {
        self.scope().isolate_in::<K>(realm)
    }

    /// Returns a scope whose root fibers receive `remap(provider)` for `K`. See
    /// [`Scope::intercept`].
    pub fn intercept<K: Key + ?Sized>(
        &self,
        remap: impl Fn(Arc<K::Value>) -> Arc<K::Value> + Send + Sync + 'static,
    ) -> Scope {
        self.scope().intercept::<K>(remap)
    }

    /// Returns a scope whose root fibers (and their descendants) parent their `cordis.activate`
    /// and `cordis.deactivate` tracing spans to `span`. See [`Scope::in_span`].
    pub fn in_span(&self, span: Span) -> Scope {
        self.scope().in_span(span)
    }

    /// Inserts a root fiber that runs `run` whenever `K` has an active provider in the shared
    /// realm.
    ///
    /// The returned [`Fiber`] reads its status or disposes of it. To watch `K` in another realm,
    /// call [`Scope::when`] on [`isolate_in`](App::isolate_in). See [`Cx::when`](crate::Cx::when).
    ///
    /// # Errors
    ///
    /// Returns an error when the app has stopped.
    pub fn when<K: Key + ?Sized>(&self, run: impl WhenAction<K>) -> crate::Result<Fiber<When<K>>> {
        self.scope().when::<K>(run)
    }

    /// Returns a live [`Optional<K>`] handle backed by a root [`when`](App::when) fiber in the
    /// shared realm.
    ///
    /// Create the handle once and store or clone it; dropping the last clone (or calling
    /// [`Optional::dispose`]) retires the backing fiber. To watch `K` in another realm, call
    /// [`Scope::optional`] on [`isolate_in`](App::isolate_in). See [`Optional`].
    ///
    /// # Errors
    ///
    /// Returns an error when the app has stopped.
    pub fn optional<K: Key + ?Sized>(&self) -> crate::Result<Optional<K>> {
        self.scope().optional::<K>()
    }

    fn scope(&self) -> Scope {
        Scope::new(Env::default(), Spawner::App(self.commands.downgrade()))
    }

    /// Replaces a fiber's JSON configuration; an active fiber reloads, and its consumers with it.
    ///
    /// Applies to fibers inserted with [`insert`](App::insert) or by a [`Loader`](crate::Loader).
    /// A fiber instantiated with `plugin`, `provide`, `when`, or `optional` uses typed
    /// configuration (updated through its [`Fiber`] handle for `plugin` and `provide`); a JSON
    /// update of one is ignored with a warning, and the fiber keeps running as it was.
    pub fn update(&self, id: FiberId, config: Value) {
        self.send(Command::Update { id, config: Config::Json(config), cause: Span::current() });
    }

    /// Retires a fiber. It deactivates after its consumers, then is discarded.
    pub fn remove(&self, id: FiberId) {
        self.send(Command::Remove { id, cause: Span::current() });
    }

    /// Returns a fiber's state, or `None` once the fiber has been discarded.
    pub async fn status(&self, id: FiberId) -> Option<Status> {
        let (reply, answer) = oneshot::channel();
        self.send(Command::Status { id, reply });
        answer.await.expect("the orchestrator replies to every command")
    }

    /// Returns the configuration a fiber runs with, or `None` once it has been removed.
    pub(crate) async fn config(&self, id: FiberId) -> Option<Value> {
        let (reply, answer) = oneshot::channel();
        self.send(Command::Config { id, reply });
        answer.await.expect("the orchestrator replies to every command")
    }

    /// Returns the non-retired fibers (active or not) that declare each provided slot, excluding
    /// fibers under a retired ancestor.
    pub(crate) async fn provided_slots(&self) -> HashMap<Slot, Vec<FiberId>> {
        let (reply, answer) = oneshot::channel();
        self.send(Command::ProvidedSlots { reply });
        answer.await.expect("the orchestrator replies to every command")
    }

    /// Returns the fiber a fiber was instantiated under, or `None` for a root fiber and once
    /// the fiber has been discarded.
    pub async fn parent(&self, id: FiberId) -> Option<FiberId> {
        let (reply, answer) = oneshot::channel();
        self.send(Command::Parent { id, reply });
        answer.await.expect("the orchestrator replies to every command")
    }

    /// Returns the active provider of `K` in the shared realm, if any, as of when the future is
    /// first polled. The future does not keep the app alive; once the app is dropped it returns
    /// `None`.
    ///
    /// For host code. A component reads its providers through `cx.deps()` (or `cx.when()` /
    /// `cx.optional()` for optional keys), which tracks them.
    pub fn get<K: Key + ?Sized>(&self) -> impl Future<Output = Option<Arc<K::Value>>> + Send + use<K> {
        self.get_in::<K>(&Realm::shared())
    }

    /// Returns the active provider of `K` in `realm`, if any. See [`get`](App::get).
    pub fn get_in<K: Key + ?Sized>(
        &self,
        realm: &Realm,
    ) -> impl Future<Output = Option<Arc<K::Value>>> + Send + use<K> {
        // A plain `fn` rather than an `async fn`: the compiler cannot prove an `async fn`
        // generic over `dyn Trait` keys `Send`, so it could not be awaited in a spawned task.
        // The future asks when first polled, like an `async fn`, and holds the app only weakly
        // until then, so a future nobody awaits does not keep the app running.
        let commands = self.commands.downgrade();
        let slot = Slot { key: KeyId::of::<K>(), realm: realm.clone() };
        async move {
            // The app was dropped, and with it every provider.
            let commands = commands.upgrade()?;
            let (reply, answer) = oneshot::channel();
            commands.send(Command::Get { slot, reply }).expect("the orchestrator runs while a handle exists");
            let value = answer.await.expect("the orchestrator replies to every command");
            value.map(|value| value.get::<K>())
        }
    }

    /// Waits until no activation or deactivation is in flight and every fiber has settled.
    pub async fn settled(&self) {
        let (reply, answer) = oneshot::channel();
        self.send(Command::Settled { reply });
        answer.await.expect("the orchestrator replies to every command");
    }

    /// Retires every fiber and waits until all of them have been torn down.
    pub async fn shutdown(&self) {
        self.send(Command::RemoveAll { cause: Span::current() });
        self.settled().await;
    }

    fn send(&self, command: Command) {
        self.commands.send(command).expect("the orchestrator runs while a handle exists");
    }
}

impl Default for App {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) enum Command {
    Insert {
        id: FiberId,
        factory: Arc<Factory>,
        config: Config,
        env: Env,
        row: Option<Arc<str>>,
        parent: Option<Owner>,
        cause: Span,
    },
    Update {
        id: FiberId,
        config: Config,
        cause: Span,
    },
    Remove {
        id: FiberId,
        cause: Span,
    },
    RemoveAll {
        cause: Span,
    },
    Status {
        id: FiberId,
        reply: oneshot::Sender<Option<Status>>,
    },
    Config {
        id: FiberId,
        reply: oneshot::Sender<Option<Value>>,
    },
    Parent {
        id: FiberId,
        reply: oneshot::Sender<Option<FiberId>>,
    },
    Get {
        slot: Slot,
        reply: oneshot::Sender<Option<Erased>>,
    },
    ProvidedSlots {
        reply: oneshot::Sender<HashMap<Slot, Vec<FiberId>>>,
    },
    Settled {
        reply: oneshot::Sender<()>,
    },
    /// Replies once the fiber is not mid-transition, with its state then, or `None` once it has
    /// been discarded.
    Ready {
        id: FiberId,
        reply: oneshot::Sender<Option<Status>>,
    },
    /// A step the orchestrator spawned has finished. It shares the command queue, so it is
    /// handled after every command the step sent before finishing, such as a child's insert.
    Finished(Event),
}

/// One activation of a fiber: it owns the children it instantiates until it unloads, and it is
/// what a consumer's view records as its provider, so a provider that restarts counts as new.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Owner {
    pub(crate) id: FiberId,
    token: u64,
}

/// A fiber's handle to the orchestrator, carried by its `Cx`.
///
/// The sender is weak, so a `Cx` a component keeps does not keep the orchestrator running.
#[derive(Clone)]
pub(crate) struct Control {
    commands: WeakUnboundedSender<Command>,
    owner: Owner,
    /// The context the fiber was inserted under, which its children inherit.
    env: Env,
    /// The undo list of this activation.
    undo: UndoHandle,
    /// Cancelled once this run should stop: its activation was diverted, or the fiber leaves.
    cancel: CancellationToken,
    /// Cleared by the orchestrator once this run may no longer instantiate children.
    owns_children: Arc<AtomicBool>,
}

impl Control {
    pub(crate) fn id(&self) -> FiberId {
        self.owner.id
    }

    pub(crate) fn env(&self) -> &Env {
        &self.env
    }

    pub(crate) fn undo(&self) -> &UndoHandle {
        &self.undo
    }

    pub(crate) fn cancel(&self) -> &CancellationToken {
        &self.cancel
    }

    /// Returns the fiber's own context, from which its children derive theirs.
    pub(crate) fn scope(&self) -> Scope {
        Scope::new(self.env.clone(), Spawner::Fiber(self.clone()))
    }
}

/// Where a [`Scope`] inserts fibers: as root fibers of the app, or as children of one
/// activation, which the orchestrator retires when that activation ends.
#[derive(Clone)]
pub(crate) enum Spawner {
    App(WeakUnboundedSender<Command>),
    Fiber(Control),
}

/// Why [`Fiber::ready`] returned no status.
#[derive(Debug, thiserror::Error)]
enum NotReady {
    #[error("the fiber's activation failed: {0}")]
    Failed(String),
    #[error("the fiber has been discarded, or the app has stopped")]
    Gone,
}

/// Why a [`Scope`] inserted no fiber.
#[derive(Debug, thiserror::Error)]
enum Refused {
    #[error("the fiber's activation has ended, so it cannot instantiate children")]
    Ended,
    #[error("the app has stopped")]
    Stopped,
}

impl Spawner {
    pub(crate) fn commands(&self) -> Option<UnboundedSender<Command>> {
        match self {
            Spawner::App(commands) => commands.upgrade(),
            Spawner::Fiber(control) => control.commands.upgrade(),
        }
    }

    pub(crate) fn insert<C: 'static>(
        &self,
        factory: Arc<Factory>,
        config: Config,
        env: Env,
    ) -> crate::Result<Fiber<C>> {
        let commands = self.commands().ok_or(Refused::Stopped)?;
        let parent = match self {
            Spawner::App(_) => None,
            Spawner::Fiber(control) => {
                if !(control.owns_children.load(Ordering::Acquire) && control.undo.is_open()) {
                    return Err(Refused::Ended.into());
                }
                Some(control.owner)
            }
        };
        let id = FiberId::next();
        let cause = Span::current();
        commands
            .send(Command::Insert { id, factory, config, env, row: None, parent, cause })
            .map_err(|_| Refused::Stopped)?;
        let fiber = Fiber { id, commands: commands.downgrade(), disposed: Arc::default(), component: PhantomData };
        if let Spawner::Fiber(control) = self {
            control.undo.push(Retire(fiber.clone()));
        }
        Ok(fiber)
    }
}

/// A view of a fiber of component `C`, returned by [`Cx::plugin`](crate::Cx::plugin) and the
/// other `plugin` and `when` methods.
///
/// The handle does not own the fiber: dropping it changes nothing, and the parent's activation
/// retires the child when it ends. Use [`dispose`](Fiber::dispose) to retire it sooner, for
/// example when an agent finishes its task. Clones refer to the same fiber, and the handle does
/// not keep the app running.
pub struct Fiber<C> {
    id: FiberId,
    commands: WeakUnboundedSender<Command>,
    /// Set by `dispose` on any clone.
    disposed: Arc<AtomicBool>,
    component: PhantomData<fn() -> C>,
}

impl<C> Clone for Fiber<C> {
    fn clone(&self) -> Self {
        Self { id: self.id, commands: self.commands.clone(), disposed: self.disposed.clone(), component: PhantomData }
    }
}

impl<C> fmt::Debug for Fiber<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fiber").field("id", &self.id).field("disposed", &self.disposed).finish_non_exhaustive()
    }
}

impl<C: Component> Fiber<C>
where
    C::Config: Clone + Sync,
{
    /// Replaces the fiber's configuration, passed in memory like the one it was instantiated
    /// with; an active fiber reloads, and its consumers with it.
    ///
    /// The handle knows its component, so a configuration of another type does not compile:
    ///
    /// ```compile_fail
    /// # use cordis::{App, Component, Cx, Result, component};
    /// #[derive(Clone)]
    /// struct Settings {
    ///     limit: u32,
    /// }
    ///
    /// #[component(config = Settings)]
    /// struct Worker;
    ///
    /// impl Component for Worker {
    ///     async fn activate(_: Cx<Self>, _: Settings) -> Result<Self> {
    ///         Ok(Worker)
    ///     }
    /// }
    ///
    /// # async fn run(app: App) -> Result<()> {
    /// let worker = app.plugin::<Worker>(Settings { limit: 1 })?;
    /// worker.update(serde_json::json!({ "limit": 2 }));
    /// # Ok(())
    /// # }
    /// ```
    pub fn update(&self, config: C::Config) {
        self.send(Command::Update { id: self.id, config: Config::Typed(Arc::new(config)), cause: Span::current() });
    }
}

impl<C> Fiber<C> {
    /// Returns the fiber's id, for use with [`App`].
    pub fn id(&self) -> FiberId {
        self.id
    }

    /// Returns the fiber's state, or `None` once it has been discarded or the app has stopped.
    pub async fn status(&self) -> Option<Status> {
        let (reply, answer) = oneshot::channel();
        self.send(Command::Status { id: self.id, reply });
        answer.await.ok().flatten()
    }

    /// Waits until the fiber has stopped changing, like awaiting a fiber in TypeScript Cordis.
    ///
    /// It resolves once no activation or teardown of the fiber is in flight:
    ///
    /// - `Ok(Status::Active)` when it is running,
    /// - `Ok(Status::Inactive)` when it is waiting, for a provider of one of its dependencies or
    ///   for a key it provides to free up, and cannot start without a new command.
    ///
    /// A fiber that is loading, reloading, or unloading is waited for, through as many steps as it
    /// takes to settle. So is an inactive fiber that is about to start: every dependency it is
    /// missing has a provider that is itself starting up (however many levels up the chain), and
    /// every key it provides that another fiber holds is held by one that is itself starting or
    /// stopping. It is not waited for when anything keeps it inactive for good, such as a
    /// dependency nobody has instantiated or a competitor that stays active, so `ready` cannot
    /// hang on those.
    ///
    /// ```
    /// # use cordis::{Component, Cx, Result, Status, component};
    /// #[component]
    /// struct Agent;
    ///
    /// impl Component for Agent {
    ///     async fn activate(_: Cx<Self>, _: ()) -> Result<Self> {
    ///         Ok(Agent)
    ///     }
    /// }
    ///
    /// #[component]
    /// struct Server;
    ///
    /// impl Component for Server {
    ///     async fn activate(cx: Cx<Self>, _: ()) -> Result<Self> {
    ///         let agent = cx.plugin::<Agent>(())?;
    ///         assert_eq!(agent.ready().await?, Status::Active);
    ///         Ok(Server)
    ///     }
    /// }
    /// ```
    ///
    /// Waiting inside `activate` for a child that depends on a key this fiber provides returns
    /// `Inactive` rather than waiting for this fiber, which publishes its keys only once
    /// `activate` returns. The same holds for any ancestor whose activation is still running.
    ///
    /// # Errors
    ///
    /// Returns an error when the fiber's activation failed (with its message), or when the fiber
    /// has been discarded or the app has stopped.
    pub fn ready(&self) -> impl Future<Output = crate::Result<Status>> + Send + use<C> {
        // Only the sender and id are captured, so the future is `Send` even for a fiber of
        // `When<dyn Trait>`, and it does not keep the app running.
        let commands = self.commands.clone();
        let id = self.id;
        async move {
            let (reply, answer) = oneshot::channel();
            let sent = commands.upgrade().is_some_and(|commands| commands.send(Command::Ready { id, reply }).is_ok());
            if !sent {
                return Err(NotReady::Gone.into());
            }
            match answer.await.ok().flatten() {
                Some(Status::Failed(error)) => Err(NotReady::Failed(error).into()),
                Some(status) => Ok(status),
                None => Err(NotReady::Gone.into()),
            }
        }
    }

    /// Retires the fiber now. It deactivates after its consumers, then is discarded.
    pub fn dispose(&self) {
        self.disposed.store(true, Ordering::Relaxed);
        self.send(Command::Remove { id: self.id, cause: Span::current() });
    }

    pub(crate) fn erase(self) -> Fiber<()> {
        Fiber { id: self.id, commands: self.commands, disposed: self.disposed, component: PhantomData }
    }

    fn send(&self, command: Command) {
        if let Some(commands) = self.commands.upgrade() {
            let _ = commands.send(command);
        }
    }
}

/// Retiring a child: an inverse of the parent run that instantiated it (Def 52), so it takes its
/// place in that run's undo list. The parent does not wait for the child to leave. Once the
/// child has been disposed through its handle, the entry is finished and the list can drop it,
/// so a parent that runs a child per request doesn't accumulate them.
struct Retire<C>(Fiber<C>);

impl<C: 'static> Dispose for Retire<C> {
    fn dispose(self) -> impl Future<Output = ()> + Send + 'static {
        self.0.dispose();
        std::future::ready(())
    }

    fn is_finished(&self) -> bool {
        self.0.disposed.load(Ordering::Relaxed)
    }
}

pub(crate) enum Event {
    /// An activation task ended. `outcome` is `None` when the activation was cancelled and
    /// returned without an instance.
    Loaded {
        id: FiberId,
        token: u64,
        outcome: Option<Result<Box<dyn Instance>, String>>,
        /// The span of the activation, so the steps it unblocks can link back to it.
        span: Span,
    },
    Deactivated {
        id: FiberId,
        /// The span of the teardown, so the steps it unblocks can link back to it.
        span: Span,
    },
}

/// The provider of each dependency, in declaration order: the provider fiber and the activation
/// of it that published the key. A provider that is replaced, reloaded, or restarted after a
/// failure changes the view, so its consumers reload or retry. (The paper reinserts a revised
/// fiber as a new one, §4.4; a `FiberId` survives a configuration change, so the activation tells
/// them apart.)
#[derive(Clone, Debug, PartialEq, Eq)]
struct View(Vec<(Slot, Owner)>);

impl View {
    fn providers(&self) -> impl Iterator<Item = FiberId> + '_ {
        self.0.iter().map(|(_, provider)| provider.id)
    }
}

/// The view and configuration epoch a fiber activated against.
struct Committed {
    view: View,
    epoch: u64,
}

enum State {
    Inactive,
    Loading { token: u64, cancel: CancellationToken },
    Active { instance: Box<dyn Instance>, cancel: CancellationToken },
    Leaving { instance: Box<dyn Instance> },
    Deactivating,
    Failed { view: View, epoch: u64, error: String },
}

impl State {
    fn status(&self) -> Status {
        match self {
            State::Inactive => Status::Inactive,
            State::Loading { .. } => Status::Loading,
            State::Active { .. } => Status::Active,
            State::Leaving { .. } => Status::Leaving,
            State::Deactivating => Status::Deactivating,
            State::Failed { error, .. } => Status::Failed(error.clone()),
        }
    }
}

struct Entry {
    factory: Arc<Factory>,
    config: Config,
    /// The context the fiber was inserted under.
    env: Env,
    /// The loader row id, when mounted by [`Loader`](crate::Loader).
    row: Option<Arc<str>>,
    /// Where each dependency key resolves under `env`, in declaration order.
    deps: Vec<Slot>,
    /// Where each provided key is published under `env`.
    provides: Vec<Slot>,
    /// The activation this fiber was instantiated under, or `None` for a root fiber.
    parent: Option<Owner>,
    /// The activation that owns children created through this fiber's `Cx`: set when an
    /// activation begins, cleared when it ends and its children are retired.
    owner: Option<u64>,
    /// Shared with the current run's `Control`; cleared when the run may no longer have children.
    owns_children: Arc<AtomicBool>,
    epoch: u64,
    retired: bool,
    committed: Option<Committed>,
    state: State,
}

struct Orchestrator {
    commands: WeakUnboundedSender<Command>,
    fibers: IdMap<Entry>,
    /// Active provisions, by key and realm, with the activation that published each. Only
    /// `Active` fibers appear here.
    table: HashMap<Slot, (Owner, Erased)>,
    /// The fiber that holds each provided slot, from the start of its activation until it has
    /// fully stopped. A slot has at most one holder, so two providers never run at once.
    holders: HashMap<Slot, FiberId>,
    /// Fibers to settle when a slot's provider changes: dependents and competing providers.
    watchers: HashMap<Slot, Vec<FiberId>>,
    /// Number of committed views that name each fiber.
    relied: IdMap<u32>,
    dirty: VecDeque<FiberId>,
    in_flight: usize,
    next_token: u64,
    bus: Events,
    waiters: Vec<oneshot::Sender<()>>,
    /// `Fiber::ready` calls waiting for their fiber to stop changing.
    ready: Vec<(FiberId, oneshot::Sender<Option<Status>>)>,
}

impl Orchestrator {
    fn new(commands: WeakUnboundedSender<Command>, bus: Events) -> Self {
        Self {
            commands,
            fibers: IdMap::default(),
            table: HashMap::new(),
            holders: HashMap::new(),
            watchers: HashMap::new(),
            relied: IdMap::default(),
            dirty: VecDeque::new(),
            in_flight: 0,
            next_token: 0,
            bus,
            waiters: Vec::new(),
            ready: Vec::new(),
        }
    }

    async fn run(mut self, mut commands: mpsc::UnboundedReceiver<Command>) {
        while let Some(command) = commands.recv().await {
            let cause = match command {
                Command::Finished(event) => self.event(event),
                command => self.command(command),
            };
            while let Some(id) = self.dirty.pop_front() {
                self.settle(id, cause.as_ref());
            }
            drop(cause);
            self.answer_ready();
            if self.in_flight == 0 {
                for waiter in self.waiters.drain(..) {
                    let _ = waiter.send(());
                }
            }
        }
        self.drop_consumers_first();
    }

    fn command(&mut self, command: Command) -> Option<Span> {
        match command {
            Command::Insert { id, factory, config, env, row, parent, cause } => {
                // The caller checked that its run may still have children, but the run can end
                // between that check and this insert. Such a child is dropped before it can
                // activate; the `Remove` its parent's undo list sends for it finds nothing.
                // Inserts sent during `activate` arrive before the activation's `Finished`, on the
                // same queue, so they still find the run owning children here.
                if parent.is_some_and(|parent| !self.owns_children(parent)) {
                    return None;
                }
                let deps: Vec<Slot> = factory.deps.iter().map(|key| env.slot(*key)).collect();
                let provides: Vec<Slot> = factory.provides.iter().map(|key| env.slot(*key)).collect();
                let watched: Vec<Slot> = deps.iter().chain(&provides).cloned().collect();
                self.fibers.insert(
                    id,
                    Entry {
                        factory,
                        config,
                        env,
                        row,
                        deps,
                        provides,
                        parent,
                        owner: None,
                        owns_children: Arc::default(),
                        epoch: 0,
                        retired: false,
                        committed: None,
                        state: State::Inactive,
                    },
                );
                for key in watched {
                    self.watchers.entry(key).or_default().push(id);
                }
                self.relied.insert(id, 0);
                self.dirty.push_back(id);
                Some(cause)
            }
            Command::Update { id, config, cause } => {
                if let Some(fiber) = self.fibers.get_mut(id) {
                    // A fiber keeps the kind of configuration it was inserted with: its factory
                    // reads either JSON or a typed value, never both.
                    if matches!(fiber.config, Config::Json(_)) != matches!(config, Config::Json(_)) {
                        tracing::warn!(
                            fiber = ?id,
                            "ignored a JSON update of a typed fiber; update `plugin` fibers through their `Fiber` handle"
                        );
                        return None;
                    }
                    fiber.config = config;
                    fiber.epoch += 1;
                    self.dirty.push_back(id);
                    return Some(cause);
                }
                None
            }
            Command::Remove { id, cause } => {
                if let Some(fiber) = self.fibers.get_mut(id) {
                    fiber.retired = true;
                    self.dirty.push_back(id);
                    return Some(cause);
                }
                None
            }
            Command::RemoveAll { cause } => {
                for (id, fiber) in self.fibers.iter_mut() {
                    fiber.retired = true;
                    self.dirty.push_back(id);
                }
                Some(cause)
            }
            Command::Status { id, reply } => {
                let _ = reply.send(self.fibers.get(id).map(|fiber| fiber.state.status()));
                None
            }
            Command::Config { id, reply } => {
                // Only the loader asks, and its fibers are always configured with JSON.
                let config = self.fibers.get(id).filter(|fiber| !fiber.retired).and_then(|fiber| match &fiber.config {
                    Config::Json(value) => Some(value.clone()),
                    Config::Typed(_) => None,
                });
                let _ = reply.send(config);
                None
            }
            Command::Parent { id, reply } => {
                let _ = reply.send(self.fibers.get(id).and_then(|fiber| fiber.parent).map(|parent| parent.id));
                None
            }
            Command::Get { slot, reply } => {
                let _ = reply.send(self.table.get(&slot).map(|(_, value)| value.clone()));
                None
            }
            Command::ProvidedSlots { reply } => {
                let mut slots: HashMap<Slot, Vec<FiberId>> = HashMap::new();
                for (id, fiber) in self.fibers.iter() {
                    if self.is_not_retired(id) {
                        for slot in &fiber.provides {
                            slots.entry(slot.clone()).or_default().push(id);
                        }
                    }
                }
                let _ = reply.send(slots);
                None
            }
            Command::Settled { reply } => {
                self.waiters.push(reply);
                None
            }
            Command::Ready { id, reply } => {
                self.ready.push((id, reply));
                None
            }
            Command::Finished(_) => unreachable!("handled by `run`"),
        }
    }

    /// Whether `id` and every ancestor up to its root are not retired (active or not).
    fn is_not_retired(&self, mut id: FiberId) -> bool {
        while let Some(fiber) = self.fibers.get(id) {
            if fiber.retired {
                return false;
            }
            match fiber.parent {
                Some(parent) => id = parent.id,
                None => return true,
            }
        }
        false
    }

    /// Answers the `Fiber::ready` calls whose fiber has stopped changing (see
    /// [`changing`](Self::changing)), or has been discarded. Called once the fibers have settled
    /// after each message, so a fiber that is about to start loading is already `Loading` here.
    fn answer_ready(&mut self) {
        for (id, reply) in std::mem::take(&mut self.ready) {
            if self.fibers.contains_key(id) && self.changing(&self.loading_ancestors(id)).contains(&id) {
                // Keep waiting, unless the caller gave up.
                if !reply.is_closed() {
                    self.ready.push((id, reply));
                }
            } else {
                let _ = reply.send(self.fibers.get(id).map(|fiber| fiber.state.status()));
            }
        }
    }

    /// The ancestors of `id` whose activation that instantiated it is still running. Such an
    /// ancestor may be the caller of `ready`, awaiting it inside `activate`, so waiting for the
    /// ancestor to finish loading could never end: it counts as not changing.
    fn loading_ancestors(&self, id: FiberId) -> HashSet<FiberId> {
        let mut ancestors = HashSet::new();
        let mut parent = self.fibers.get(id).and_then(|fiber| fiber.parent);
        while let Some(owner) = parent {
            let Some(fiber) = self.fibers.get(owner.id) else { break };
            if matches!(fiber.state, State::Loading { token, .. } if token == owner.token) {
                ancestors.insert(owner.id);
            }
            parent = fiber.parent;
        }
        ancestors
    }

    /// The fibers that are still changing, so they may start, stop, or restart without any new
    /// command: a step of theirs is in flight (unless they are in `settled`), or they are inactive
    /// and everything that keeps them from starting is itself changing. That is, each missing
    /// dependency has a provider that is changing, and each key they provide that another fiber
    /// holds is held by a fiber that is changing. One missing dependency nobody is bringing up, or
    /// one `Active` competitor, keeps a fiber inactive whatever else happens, so it is not changing.
    ///
    /// Built bottom-up, like a topological sort: each inactive fiber counts its open blockers, and
    /// each fiber that turns out to be changing clears the blockers waiting on it, adding any
    /// fiber left with none. Each fiber, dependency, and provided key is handled once, so this is
    /// linear in their number. Fibers that only wait on each other in a cycle are never added,
    /// whichever fiber `ready` was called on.
    fn changing(&self, settled: &HashSet<FiberId>) -> HashSet<FiberId> {
        // Open blockers per inactive fiber, and who waits for a provider of a key or for a fiber.
        let mut open: HashMap<FiberId, usize> = HashMap::new();
        let mut on_key: HashMap<&Slot, Vec<FiberId>> = HashMap::new();
        let mut on_fiber: HashMap<FiberId, Vec<FiberId>> = HashMap::new();
        let mut queue = Vec::new();
        for (id, fiber) in self.fibers.iter() {
            match fiber.state {
                State::Loading { .. } | State::Leaving { .. } | State::Deactivating if !settled.contains(&id) => {
                    queue.push(id);
                }
                State::Inactive if !fiber.retired => {
                    for slot in fiber.deps.iter().filter(|slot| !self.table.contains_key(*slot)) {
                        *open.entry(id).or_default() += 1;
                        on_key.entry(slot).or_default().push(id);
                    }
                    for slot in &fiber.provides {
                        if let Some(&holder) = self.holders.get(slot)
                            && holder != id
                        {
                            *open.entry(id).or_default() += 1;
                            on_fiber.entry(holder).or_default().push(id);
                        }
                    }
                }
                _ => {}
            }
        }
        let mut changing: HashSet<FiberId> = queue.iter().copied().collect();
        while let Some(id) = queue.pop() {
            // One changing provider is enough for a key, so its waiters are cleared only once.
            let keys = self.fibers[id].provides.iter().filter_map(|slot| on_key.remove(slot));
            for waiter in keys.chain(on_fiber.remove(&id)).flatten() {
                let blockers = open.get_mut(&waiter).expect("a waiter counts its blockers");
                *blockers -= 1;
                if *blockers == 0 && changing.insert(waiter) {
                    queue.push(waiter);
                }
            }
        }
        changing
    }

    /// Whether `owner` may still instantiate children: it is the fiber's current activation, and
    /// the fiber has not started leaving nor had that activation end.
    fn owns_children(&self, owner: Owner) -> bool {
        self.fibers
            .get(owner.id)
            .is_some_and(|fiber| fiber.owner == Some(owner.token) && fiber.owns_children.load(Ordering::Relaxed))
    }

    /// Ends the fiber's ownership of its children and retires them (rule O-Retire, applied by
    /// the parent's accumulator). The parent does not wait for them to leave.
    fn retire_children(&mut self, id: FiberId) {
        self.fibers[id].owns_children.store(false, Ordering::Release);
        let Some(token) = self.fibers[id].owner.take() else { return };
        let owner = Owner { id, token };
        for (child, fiber) in self.fibers.iter_mut() {
            if fiber.parent == Some(owner) && !fiber.retired {
                fiber.retired = true;
                self.dirty.push_back(child);
            }
        }
    }

    /// Handles a finished step and returns its span, the cause of the steps it unblocks.
    fn event(&mut self, event: Event) -> Option<Span> {
        self.in_flight -= 1;
        match event {
            Event::Loaded { id, token, outcome, span } => {
                self.loaded(id, token, outcome, &span);
                Some(span)
            }
            Event::Deactivated { id, span } => {
                self.deactivated(id, &span);
                Some(span)
            }
        }
    }

    /// Returns the providers the fiber should run against, or `None` when it should not run.
    fn target(&self, id: FiberId) -> Option<View> {
        let fiber = &self.fibers[id];
        if fiber.retired {
            return None;
        }
        // A key has one provider per realm, from the start of its activation until it has fully
        // stopped; a competing provider waits until the key is free.
        let contested = fiber.provides.iter().any(|slot| self.holders.get(slot).is_some_and(|holder| *holder != id));
        if contested {
            return None;
        }
        fiber
            .deps
            .iter()
            .map(|slot| self.table.get(slot).map(|(provider, _)| (slot.clone(), *provider)))
            .collect::<Option<Vec<_>>>()
            .map(View)
    }

    fn is_current(&self, id: FiberId, target: Option<&View>) -> bool {
        let fiber = &self.fibers[id];
        match (&fiber.committed, target) {
            (Some(committed), Some(target)) => committed.view == *target && committed.epoch == fiber.epoch,
            _ => false,
        }
    }

    fn settle(&mut self, id: FiberId, cause: Option<&Span>) {
        if !self.fibers.contains_key(id) {
            return;
        }
        let target = self.target(id);
        let current = self.is_current(id, target.as_ref());
        let fiber = &self.fibers[id];
        let (retired, epoch) = (fiber.retired, fiber.epoch);
        match &fiber.state {
            // A stopped fiber keeps the keys it holds only if it starts again right away, so a
            // reload does not hand them to a waiting competitor.
            State::Inactive => match target {
                Some(view) => self.begin(id, view, cause),
                None => self.stop(id, retired),
            },
            State::Failed { view, epoch: failed_epoch, .. } => match target {
                Some(target) if target != *view || *failed_epoch != epoch => self.begin(id, target, cause),
                _ => self.stop(id, retired),
            },
            State::Loading { cancel, .. } => {
                if !current {
                    cancel.cancel();
                }
            }
            State::Active { .. } => {
                if !current {
                    self.leave(id, cause);
                }
            }
            State::Leaving { .. } | State::Deactivating => {}
        }
    }

    fn activate_span(&self, id: FiberId, cause: Option<&Span>) -> Span {
        let fiber = &self.fibers[id];
        let parent = fiber.env.span();
        let span = match parent {
            Some(parent) => tracing::info_span!(
                target: "cordis::lifecycle",
                parent: parent,
                "cordis.activate",
                fiber = ?id,
                component = fiber.factory.name,
                row = fiber.row.as_deref(),
            ),
            None => tracing::info_span!(
                target: "cordis::lifecycle",
                parent: None,
                "cordis.activate",
                fiber = ?id,
                component = fiber.factory.name,
                row = fiber.row.as_deref(),
            ),
        };
        if let Some(cause) = cause
            && !cause.is_none()
            && parent.and_then(Span::id) != cause.id()
        {
            span.follows_from(cause);
        }
        span
    }

    fn deactivate_span(&self, id: FiberId, cause: Option<&Span>) -> Span {
        let fiber = &self.fibers[id];
        let parent = fiber.env.span();
        let span = match parent {
            Some(parent) => tracing::info_span!(
                target: "cordis::lifecycle",
                parent: parent,
                "cordis.deactivate",
                fiber = ?id,
                component = fiber.factory.name,
                row = fiber.row.as_deref(),
            ),
            None => tracing::info_span!(
                target: "cordis::lifecycle",
                parent: None,
                "cordis.deactivate",
                fiber = ?id,
                component = fiber.factory.name,
                row = fiber.row.as_deref(),
            ),
        };
        if let Some(cause) = cause
            && !cause.is_none()
            && parent.and_then(Span::id) != cause.id()
        {
            span.follows_from(cause);
        }
        span
    }

    fn begin(&mut self, id: FiberId, view: View, cause: Option<&Span>) {
        for provider in view.providers() {
            self.relied[provider] += 1;
        }
        let deps = view.0.iter().map(|(slot, _)| (slot.key, self.table[slot].1.clone())).collect();
        let token = self.next_token;
        self.next_token += 1;
        let cancel = CancellationToken::new();

        for slot in self.fibers[id].provides.clone() {
            self.holders.insert(slot, id);
        }
        let span = self.activate_span(id, cause);
        let owns_children = Arc::new(AtomicBool::new(true));
        let fiber = &mut self.fibers[id];
        fiber.owns_children = owns_children.clone();
        let undo = Undo::new();
        let control = Control {
            commands: self.commands.clone(),
            owner: Owner { id, token },
            env: fiber.env.clone(),
            undo: undo.handle(),
            cancel: cancel.clone(),
            owns_children,
        };
        let task = (fiber.factory.activate)(deps, fiber.config.clone(), self.bus.clone(), control);
        fiber.committed = Some(Committed { view, epoch: fiber.epoch });
        fiber.owner = Some(token);
        fiber.state = State::Loading { token, cancel: cancel.clone() };

        self.in_flight += 1;
        let commands = self.commands.clone();
        let link = span.clone();
        tokio::spawn(
            async move {
                // `activate` always runs to its end. Dropping it at an `.await` could stop it between
                // an effect and the `on_dispose` that undoes it (an async host is inertial, paper
                // §4.4); a cancelled run sees `cx.cancelled()` and returns early instead.
                let outcome = match AssertUnwindSafe(task).catch_unwind().await {
                    Ok(Ok(instance)) => Some(Ok(instance)),
                    Err(panic) if cancel.is_cancelled() => {
                        tracing::error!(fiber = ?id, panic = panic_message(&*panic), "cancelled activation panicked");
                        None
                    }
                    // A cancelled activation that returns no instance was stopped, not failed.
                    _ if cancel.is_cancelled() => None,
                    Ok(Err(error)) => Some(Err(error.to_string())),
                    Err(panic) => Some(Err(panic_message(&*panic))),
                };
                // An activation that did not produce an instance is disposed of here; an instance
                // takes the undo list with it. The run has ended, so a `Cx` kept from it sees
                // `cancelled()` resolve.
                if !matches!(outcome, Some(Ok(_))) {
                    cancel.cancel();
                    undo.run().await;
                }
                finished(&commands, Event::Loaded { id, token, outcome, span: link });
            }
            .instrument(span),
        );
    }

    fn loaded(&mut self, id: FiberId, token: u64, outcome: Option<Result<Box<dyn Instance>, String>>, cause: &Span) {
        let Some(fiber) = self.fibers.get(id) else { return };
        if !matches!(fiber.state, State::Loading { token: loading, .. } if loading == token) {
            return;
        }
        let target = self.target(id);
        let current = self.is_current(id, target.as_ref());
        match outcome {
            Some(Ok(instance)) if current => self.publish(Owner { id, token }, instance),
            Some(Ok(instance)) => {
                // The target moved while the last step ran; revert what it built. A leaving
                // fiber performs no more effects, so it may not instantiate children either.
                let fiber = &mut self.fibers[id];
                fiber.owns_children.store(false, Ordering::Release);
                fiber.state = State::Leaving { instance };
                self.try_unload(id, Some(cause));
            }
            Some(Err(error)) => {
                tracing::error!(fiber = ?id, %error, "activation failed");
                self.retire_children(id);
                let fiber = &mut self.fibers[id];
                let committed = fiber.committed.take().expect("a loading fiber has a committed view");
                fiber.state = State::Failed { view: committed.view.clone(), epoch: committed.epoch, error };
                self.release(&committed.view, cause);
                self.dirty.push_back(id);
            }
            None => {
                self.retire_children(id);
                let fiber = &mut self.fibers[id];
                let committed = fiber.committed.take().expect("a loading fiber has a committed view");
                fiber.state = State::Inactive;
                self.release(&committed.view, cause);
                self.dirty.push_back(id);
            }
        }
    }

    fn publish(&mut self, run: Owner, instance: Box<dyn Instance>) {
        let fiber = &self.fibers[run.id];
        let provisions: Vec<(Slot, Erased)> =
            instance.provisions().into_iter().map(|(key, value)| (fiber.env.slot(key), value)).collect();
        for (slot, value) in provisions {
            self.table.insert(slot.clone(), (run, value));
            self.mark(&slot);
        }
        let State::Loading { cancel, .. } = &self.fibers[run.id].state else {
            unreachable!("only a loading fiber publishes");
        };
        let cancel = cancel.clone();
        self.fibers[run.id].state = State::Active { instance, cancel };
    }

    fn leave(&mut self, id: FiberId, cause: Option<&Span>) {
        let fiber = &mut self.fibers[id];
        let State::Active { instance, cancel } = std::mem::replace(&mut fiber.state, State::Inactive) else {
            unreachable!("only an active fiber leaves");
        };
        cancel.cancel();
        fiber.owns_children.store(false, Ordering::Release);
        fiber.state = State::Leaving { instance };
        let provides = fiber.provides.clone();
        for slot in provides {
            if self.table.get(&slot).is_some_and(|(provider, _)| provider.id == id) {
                self.table.remove(&slot);
                self.mark(&slot);
            }
        }
        self.try_unload(id, cause);
    }

    /// Runs the fiber's inverse once no committed view names it.
    fn try_unload(&mut self, id: FiberId, cause: Option<&Span>) {
        if self.relied[id] > 0 || !matches!(self.fibers[id].state, State::Leaving { .. }) {
            return;
        }
        let span = self.deactivate_span(id, cause);
        let State::Leaving { instance } = std::mem::replace(&mut self.fibers[id].state, State::Deactivating) else {
            unreachable!("checked above");
        };
        self.in_flight += 1;
        let commands = self.commands.clone();
        let link = span.clone();
        tokio::spawn(
            async move {
                if let Err(panic) = AssertUnwindSafe(instance.dispose()).catch_unwind().await {
                    tracing::error!(fiber = ?id, panic = panic_message(&*panic), "disposal panicked");
                }
                finished(&commands, Event::Deactivated { id, span: link });
            }
            .instrument(span),
        );
    }

    fn deactivated(&mut self, id: FiberId, cause: &Span) {
        // The undo list retired the children; this catches any whose insertion raced with it.
        self.retire_children(id);
        let fiber = &mut self.fibers[id];
        fiber.state = State::Inactive;
        if let Some(committed) = fiber.committed.take() {
            self.release(&committed.view, cause);
        }
        self.dirty.push_back(id);
    }

    /// Frees the keys a fiber that stays stopped holds, waking the providers waiting for them,
    /// and discards the fiber once it is retired.
    fn stop(&mut self, id: FiberId, retired: bool) {
        for slot in self.fibers[id].provides.clone() {
            if self.holders.get(&slot) == Some(&id) {
                self.holders.remove(&slot);
                self.mark(&slot);
            }
        }
        if retired {
            self.discard(id);
        }
    }

    /// Drops one reliance on each provider in `view`, unloading providers that were waiting.
    fn release(&mut self, view: &View, cause: &Span) {
        for provider in view.providers() {
            self.relied[provider] -= 1;
            self.try_unload(provider, Some(cause));
        }
    }

    /// Every handle is gone, so nothing can wait for teardown any more, and each run's undo
    /// list is undone at once as its fiber drops. Drops the fibers consumers first, the order
    /// `shutdown` would undo them in, so a consumer's undos run while its providers' effects
    /// are still in place.
    fn drop_consumers_first(&mut self) {
        // Runs still activating see `cx.cancelled()`, so they end and undo their lists.
        for fiber in self.fibers.values() {
            if let State::Loading { cancel, .. } | State::Active { cancel, .. } = &fiber.state {
                cancel.cancel();
            }
        }
        loop {
            let unrelied: Vec<FiberId> =
                self.fibers.keys().filter(|id| self.relied.get(*id).is_none_or(|count| *count == 0)).collect();
            // Committed views cannot form a cycle; if one ever did, the fibers left drop with
            // the orchestrator.
            if unrelied.is_empty() {
                return;
            }
            for id in unrelied {
                let fiber = self.fibers.remove(id).expect("listed above");
                for provider in fiber.committed.iter().flat_map(|committed| committed.view.providers()) {
                    if let Some(count) = self.relied.get_mut(provider) {
                        *count -= 1;
                    }
                }
            }
        }
    }

    fn discard(&mut self, id: FiberId) {
        let fiber = self.fibers.remove(id).expect("a discarded fiber exists");
        for slot in fiber.deps.iter().chain(&fiber.provides) {
            if let Some(watchers) = self.watchers.get_mut(slot) {
                watchers.retain(|watcher| *watcher != id);
                if watchers.is_empty() {
                    // Realms come and go with the fibers in them.
                    self.watchers.remove(slot);
                }
            }
        }
        self.relied.remove(id);
    }

    fn mark(&mut self, slot: &Slot) {
        if let Some(watchers) = self.watchers.get(slot) {
            self.dirty.extend(watchers.iter().copied());
        }
    }
}

/// Reports a finished step, unless the app has been dropped and nothing waits for it.
fn finished(commands: &WeakUnboundedSender<Command>, event: Event) {
    if let Some(commands) = commands.upgrade() {
        let _ = commands.send(Command::Finished(event));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_child_disposed_through_its_handle_is_a_finished_entry() {
        let (commands, _receiver) = mpsc::unbounded_channel();
        let child: Fiber<()> = Fiber {
            id: FiberId::default(),
            commands: commands.downgrade(),
            disposed: Arc::default(),
            component: PhantomData,
        };
        let retire = Retire(child.clone());
        assert!(!retire.is_finished());
        child.dispose();
        assert!(retire.is_finished());
    }

    trait Probe: Send + Sync {}
    crate::key!(dyn Probe = "probe");

    fn insert(orchestrator: &mut Orchestrator, parent: Option<Owner>) -> FiberId {
        let id = FiberId::next();
        orchestrator.command(Command::Insert {
            id,
            factory: Arc::new(Factory::typed::<Provide<dyn Probe>>()),
            config: Config::Typed(Arc::new(())),
            env: Env::default(),
            row: None,
            parent,
            cause: Span::none(),
        });
        id
    }

    /// The race from the review of #26: the caller saw its run owning children, but the run
    /// stopped owning them before the insert arrived. The insert must not create a fiber that
    /// could activate.
    #[test]
    fn an_insert_that_arrives_after_its_run_stopped_owning_children_is_dropped() {
        let (commands, _receiver) = mpsc::unbounded_channel();
        let mut orchestrator = Orchestrator::new(commands.downgrade(), Events::default());
        let parent = insert(&mut orchestrator, None);
        let run = Owner { id: parent, token: 7 };
        orchestrator.fibers[parent].owner = Some(run.token);
        orchestrator.fibers[parent].owns_children.store(true, Ordering::Relaxed);

        let live = insert(&mut orchestrator, Some(run));
        assert!(orchestrator.fibers.contains_key(live));

        // As `leave` and `retire_children` do.
        orchestrator.fibers[parent].owns_children.store(false, Ordering::Relaxed);
        let late = insert(&mut orchestrator, Some(run));
        assert!(!orchestrator.fibers.contains_key(late));

        // A run that has been replaced, or a parent that has been discarded.
        orchestrator.fibers[parent].owns_children.store(true, Ordering::Relaxed);
        let stale = insert(&mut orchestrator, Some(Owner { id: parent, token: 6 }));
        assert!(!orchestrator.fibers.contains_key(stale));
        orchestrator.fibers.remove(parent);
        let orphan = insert(&mut orchestrator, Some(run));
        assert!(!orchestrator.fibers.contains_key(orphan));
    }
}
