//! Sync and async execution. Policies are applied outermost first.

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::{Pin, pin},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use neotales_retry::RetryPolicy;

type AttemptFut<'a, T, E> = Pin<Box<dyn Future<Output = Outcome<T, E>> + 'a>>;
type DelayFut<'a> = Pin<Box<dyn Future<Output = ()> + 'a>>;

struct HedgeAttempt<'a, T, E> {
    future: Option<AttemptFut<'a, T, E>>,
    wake: Arc<HedgeWake>,
}

struct HedgeWake {
    ready: AtomicBool,
    index: usize,
    queue: Arc<HedgeQueue>,
}

// A first poll must receive a durable waker: replacing it after Pending
// requires re-polling arbitrary user code. Defer the queue, not this bridge.
struct PrimaryWake {
    parent: Waker,
    state: Mutex<(bool, Option<Arc<HedgeWake>>)>,
}

impl Wake for PrimaryWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let target = {
            let mut state = crate::sync_util::lock(&self.state);
            state.0 = true;
            state.1.clone()
        };
        if let Some(target) = target {
            target.wake_by_ref();
        } else {
            self.parent.wake_by_ref();
        }
    }
}

struct HedgeQueue {
    ready: Mutex<VecDeque<usize>>,
    parent: Mutex<Arc<Waker>>,
}

struct HedgeSet<'a, T, E> {
    attempts: Vec<HedgeAttempt<'a, T, E>>,
    queue: Option<Arc<HedgeQueue>>,
    active: usize,
    force_cursor: usize,
    scan_completed: bool,
}

impl<T, E> HedgeSet<'_, T, E> {
    fn clear(&mut self) {
        self.attempts.clear();
        self.active = 0;
        self.queue = None;
    }

    fn update_parent(&mut self, waker: &Waker) {
        if let Some(queue) = &self.queue {
            if !crate::sync_util::lock(&queue.parent).will_wake(waker) {
                let replacement = Arc::new(waker.clone());
                let old =
                    std::mem::replace(&mut *crate::sync_util::lock(&queue.parent), replacement);
                drop(old);
            }
        } else {
            self.queue = Some(Arc::new(HedgeQueue {
                ready: Mutex::new(VecDeque::new()),
                parent: Mutex::new(Arc::new(waker.clone())),
            }));
        }
    }
}

impl Wake for HedgeWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.ready.swap(true, Ordering::AcqRel) {
            crate::sync_util::lock(&self.queue.ready).push_back(self.index);
        }
        let parent = crate::sync_util::lock(&self.queue.parent).clone();
        parent.wake_by_ref();
    }
}

impl<'a, T, E> HedgeAttempt<'a, T, E> {
    fn new(future: AttemptFut<'a, T, E>, index: usize, queue: Arc<HedgeQueue>) -> Self {
        Self {
            future: Some(future),
            wake: Arc::new(HedgeWake {
                ready: AtomicBool::new(true),
                index,
                queue,
            }),
        }
    }

    fn poll(&mut self, force: bool) -> Poll<Outcome<T, E>> {
        let Some(future) = &mut self.future else {
            return Poll::Pending;
        };
        if !self.wake.ready.swap(false, Ordering::AcqRel) && !force {
            return Poll::Pending;
        }
        let waker = Waker::from(self.wake.clone());
        let result = future.as_mut().poll(&mut Context::from_waker(&waker));
        if result.is_ready() {
            self.future = None;
        }
        result
    }
}

use crate::{
    breaker::{BreakerPermit, CircuitBreaker},
    bulkhead::Bulkhead,
    cancel::{CancelFlag, Cancellation, WakerRegistration},
    clock::Clock,
    limit::RateLimiter,
    outcome::{Class, Classified, Event, Outcome, OutcomeKind, Reason},
    pipeline::{Exec, Fallback, Hedge, Policy},
};

pub(crate) fn run_sync<T, E, Make, C, O, R, S>(
    policies: &[Policy<T, E>],
    operation: Make,
    exec: &Exec<'_>,
    classifier: C,
    mut observer: O,
    random: R,
    sleep: S,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Result<T, E>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    S: FnMut(Duration),
{
    let cancellation = exec.cancellation_flag();
    if cancellation.is_cancelled() {
        let outcome = cancelled::<T, E>(0);
        emit_direct(&mut observer, outcome.event());
        return outcome;
    }
    if policies.len() > 64 {
        let outcome = rejected(&RefCell::new(classifier), Reason::PolicyDepthExceeded, 0);
        emit_direct(&mut observer, outcome.event());
        return outcome;
    }
    let shared = Shared {
        operation: RefCell::new(operation),
        classifier: RefCell::new(classifier),
        observer: RefCell::new(observer),
        random: RefCell::new(random),
        sleep: RefCell::new(sleep),
        attempts: Cell::new(0),
        last_kind: Cell::new(OutcomeKind::Failure),
        idempotent: exec.is_idempotent(),
        bulkhead_cancellation: exec.cancellation_option(),
        cancellation,
        clock: exec.clock_ref(),
        observed: Cell::new(None),
        next_scope: Cell::new(0),
        interrupted: Cell::new(false),
        hedge_budget: Cell::new(32),
        hedge_poll_budget: Cell::new(32),
        scan_pending: Cell::new(false),
    };
    let frame = SyncFrame {
        shared: &shared,
        deadline: None,
        observed: None,
        owner: 0,
        scope_id: 0,
    };
    let outcome = prefer_caller(cancellation, dispatch_sync(policies, 0, &frame))
        .with_attempts(frame.attempts.get());
    emit(&frame.observer, outcome.event());
    outcome
}

// Driver resources live on the stack. Frames borrow these, allocating only
// observation/launch state that actually needs to be shared by child scopes.
struct Shared<'a, Make, C, O, R, S> {
    operation: RefCell<Make>,
    classifier: RefCell<C>,
    observer: RefCell<O>,
    random: RefCell<R>,
    sleep: RefCell<S>,
    attempts: Cell<u32>,
    last_kind: Cell<OutcomeKind>,
    idempotent: bool,
    bulkhead_cancellation: Option<&'a Cancellation>,
    cancellation: &'a Cancellation,
    clock: &'a dyn Clock,
    observed: Cell<Option<u64>>,
    next_scope: Cell<u64>,
    interrupted: Cell<bool>,
    hedge_budget: Cell<u32>,
    hedge_poll_budget: Cell<u32>,
    scan_pending: Cell<bool>,
}

struct SyncFrame<'a, Make, C, O, R, S> {
    shared: &'a Shared<'a, Make, C, O, R, S>,
    deadline: Option<Instant>,
    observed: Option<Rc<Cell<Option<u64>>>>,
    owner: u64,
    scope_id: u64,
}

impl<'a, Make, C, O, R, S> std::ops::Deref for SyncFrame<'a, Make, C, O, R, S> {
    type Target = Shared<'a, Make, C, O, R, S>;
    fn deref(&self) -> &Self::Target {
        self.shared
    }
}

impl<Make, C, O, R, S> SyncFrame<'_, Make, C, O, R, S> {
    // Owned scope state is the RAII guard: unwinding only drops this frame,
    // never leaving mutable deadline or observation state on its parent.
    fn scoped(&self, limit: Duration) -> Option<Self> {
        let scope_id = self.next_scope.get() + 1;
        self.next_scope.set(scope_id);
        let own = self.clock.now().checked_add(limit)?;
        let inherits = self.deadline.is_some_and(|parent| parent <= own);
        Some(Self {
            shared: self.shared,
            deadline: Some(self.deadline.map_or(own, |parent| parent.min(own))),
            observed: if inherits {
                self.observed.clone()
            } else {
                Some(Rc::new(Cell::new(None)))
            },
            owner: if inherits { self.owner } else { scope_id },
            scope_id,
        })
    }

    fn observation(&self) -> &Cell<Option<u64>> {
        self.observed.as_deref().unwrap_or(&self.shared.observed)
    }
}

fn dispatch_sync<T, E, Make, C, O, R, S>(
    policies: &[Policy<T, E>],
    index: usize,
    frame: &SyncFrame<'_, Make, C, O, R, S>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Result<T, E>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    S: FnMut(Duration),
{
    if frame.cancellation.is_cancelled() {
        return cancelled(frame.attempts.get());
    }
    let Some(policy) = policies.get(index) else {
        return leaf_sync(frame);
    };
    match policy {
        Policy::Retry(policy) => retry_sync(policies, index, *policy, frame),
        Policy::Timeout(limit) => timeout_sync(policies, index, *limit, frame),
        Policy::Breaker(breaker) => breaker_sync(policies, index, breaker, frame),
        Policy::Bulkhead(bulkhead) => bulkhead_sync(policies, index, bulkhead, frame),
        Policy::RateLimit(limiter) => limit_sync(policies, index, limiter, frame),
        Policy::Hedge(_) => rejected(&frame.classifier, Reason::AsyncOnly, frame.attempts.get()),
        Policy::Fallback(fallback) => fallback_sync(policies, index, fallback, frame),
    }
}

fn leaf_sync<T, E, Make, C, O, R, S>(frame: &SyncFrame<'_, Make, C, O, R, S>) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Result<T, E>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    if frame.cancellation.is_cancelled() {
        return cancelled(frame.attempts.get());
    }
    let attempt = next_attempt(&frame.attempts);
    let flag = flag_for(frame);
    match frame.operation.borrow_mut()(&flag) {
        Ok(value) => Outcome::Success { value, attempt },
        Err(error) => failure_or_cancel(frame, error, attempt),
    }
}

fn retry_sync<T, E, Make, C, O, R, S>(
    policies: &[Policy<T, E>],
    index: usize,
    policy: RetryPolicy,
    frame: &SyncFrame<'_, Make, C, O, R, S>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Result<T, E>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    S: FnMut(Duration),
{
    if !frame.idempotent {
        return rejected(
            &frame.classifier,
            Reason::NotIdempotent,
            frame.attempts.get(),
        );
    }
    let result = policy.run_with_sleeper(
        || {
            if frame.cancellation.is_cancelled() {
                return Ok(cancelled(frame.attempts.get()));
            }
            if frame
                .deadline
                .is_some_and(|deadline| frame.clock.now() >= deadline)
            {
                // Detection belongs to the effective (possibly inherited)
                // deadline, not necessarily the nearest timeout wrapper.
                frame.observation().set(Some(frame.owner));
                return Ok(Outcome::TimedOut {
                    class: Class::Unhandled,
                    attempt: frame.attempts.get(),
                });
            }
            let outcome = dispatch_sync(policies, index + 1, frame);
            split_retry(frame, outcome)
        },
        |_| true,
        || frame.random.borrow_mut()(),
        |delay| {
            emit(
                &frame.observer,
                Event {
                    outcome: frame.last_kind.get(),
                    attempt: frame.attempts.get(),
                    reason: Reason::Retry,
                },
            );
            frame.sleep.borrow_mut()(delay);
        },
    );
    fold_retry(result)
}

fn timeout_sync<T, E, Make, C, O, R, S>(
    policies: &[Policy<T, E>],
    index: usize,
    limit: Duration,
    frame: &SyncFrame<'_, Make, C, O, R, S>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Result<T, E>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    S: FnMut(Duration),
{
    let Some(scope) = frame.scoped(limit) else {
        return timed_out(&frame.classifier, frame.attempts.get());
    };
    let outcome = dispatch_sync(policies, index + 1, &scope);
    apply_sync_timeout(&scope, outcome)
}

fn breaker_sync<T, E, Make, C, O, R, S>(
    policies: &[Policy<T, E>],
    index: usize,
    breaker: &CircuitBreaker,
    frame: &SyncFrame<'_, Make, C, O, R, S>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Result<T, E>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    S: FnMut(Duration),
{
    match breaker.try_admit() {
        Err(_) => rejected(&frame.classifier, Reason::BreakerOpen, frame.attempts.get()),
        Ok(guard) => {
            if guard.transition().is_some() {
                emit_half_open(frame, frame.attempts.get());
            }
            let outcome = dispatch_sync(policies, index + 1, frame);
            finish_breaker(guard, frame, outcome)
        }
    }
}

fn bulkhead_sync<T, E, Make, C, O, R, S>(
    policies: &[Policy<T, E>],
    index: usize,
    bulkhead: &Bulkhead,
    frame: &SyncFrame<'_, Make, C, O, R, S>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Result<T, E>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    S: FnMut(Duration),
{
    let Some(_permit) = bulkhead.acquire_optional(frame.bulkhead_cancellation) else {
        return absent(frame);
    };
    dispatch_sync(policies, index + 1, frame)
}

fn limit_sync<T, E, Make, C, O, R, S>(
    policies: &[Policy<T, E>],
    index: usize,
    limiter: &RateLimiter,
    frame: &SyncFrame<'_, Make, C, O, R, S>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Result<T, E>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    S: FnMut(Duration),
{
    if !limiter.try_acquire() {
        return rejected(&frame.classifier, Reason::RateLimited, frame.attempts.get());
    }
    dispatch_sync(policies, index + 1, frame)
}

fn fallback_sync<T, E, Make, C, O, R, S>(
    policies: &[Policy<T, E>],
    index: usize,
    fallback: &Fallback<T, E>,
    frame: &SyncFrame<'_, Make, C, O, R, S>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Result<T, E>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    S: FnMut(Duration),
{
    let outcome = prefer_caller(
        frame.cancellation,
        dispatch_sync(policies, index + 1, frame),
    );
    if frame.observation().get().is_some() || !handled(&frame.classifier, &outcome) {
        return outcome;
    }
    apply_fallback(fallback, frame, outcome.attempt())
}

pub(crate) async fn run_async<T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    policies: &[Policy<T, E>],
    operation: Make,
    exec: &Exec<'_>,
    classifier: C,
    mut observer: O,
    random: R,
    sleep: Sleep,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    let cancellation = exec.cancellation_flag();
    if cancellation.is_cancelled() {
        let outcome = cancelled::<T, E>(0);
        emit_direct(&mut observer, outcome.event());
        return outcome;
    }
    if policies.len() > 64 {
        let outcome = rejected(&RefCell::new(classifier), Reason::PolicyDepthExceeded, 0);
        emit_direct(&mut observer, outcome.event());
        return outcome;
    }
    let shared = Shared {
        operation: RefCell::new(operation),
        classifier: RefCell::new(classifier),
        observer: RefCell::new(observer),
        random: RefCell::new(random),
        sleep: RefCell::new(sleep),
        attempts: Cell::new(0),
        last_kind: Cell::new(OutcomeKind::Failure),
        idempotent: exec.is_idempotent(),
        bulkhead_cancellation: exec.cancellation_option(),
        cancellation,
        clock: exec.clock_ref(),
        observed: Cell::new(None),
        next_scope: Cell::new(0),
        interrupted: Cell::new(false),
        hedge_budget: Cell::new(32),
        hedge_poll_budget: Cell::new(32),
        scan_pending: Cell::new(false),
    };
    let frame = AsyncFrame {
        shared: &shared,
        deadline: None,
        observed: None,
        hedge_launch: None,
        owner: 0,
        scope_id: 0,
        barrier: None,
    };
    // This scope drops the operation, backoff, admissions and hedge losers
    // before the terminal observer is invoked.
    let outcome = {
        let mut run = pin!(async {
            if policies.is_empty() {
                leaf_async(&frame).await
            } else {
                dispatch_async(policies, 0, &frame).await
            }
        });
        let mut registration = WakerRegistration::default();
        std::future::poll_fn(|cx| {
            // Bound launches and ready-branch polls across the execution tree
            // for this executor tick.
            frame.hedge_budget.set(32);
            frame.hedge_poll_budget.set(32);
            frame.scan_pending.set(false);
            if let Some(cancel) = frame.bulkhead_cancellation {
                registration.update(cancel, cx.waker());
            }
            // Poll already-started work even after cancellation, for ready
            // success. Every dispatch boundary prevents new admissions.
            if let Poll::Ready(outcome) = run.as_mut().poll(cx) {
                return Poll::Ready(prefer_caller(cancellation, outcome));
            }
            if cancellation.is_cancelled() && !frame.scan_pending.get() {
                return Poll::Ready(cancelled(frame.attempts.get()));
            }
            Poll::Pending
        })
        .await
    };
    let outcome = outcome.with_attempts(frame.attempts.get());
    emit(&frame.observer, outcome.event());
    outcome
}

type DeadlineBarrier<'a> = dyn Fn(&mut Context<'_>, bool) -> bool + 'a;

struct AsyncFrame<'a, Make, C, O, R, Sleep> {
    shared: &'a Shared<'a, Make, C, O, R, Sleep>,
    deadline: Option<Instant>,
    observed: Option<Rc<Cell<Option<u64>>>>,
    hedge_launch: Option<Rc<Cell<bool>>>,
    owner: u64,
    scope_id: u64,
    barrier: Option<&'a DeadlineBarrier<'a>>,
}

impl<'a, Make, C, O, R, S> std::ops::Deref for AsyncFrame<'a, Make, C, O, R, S> {
    type Target = Shared<'a, Make, C, O, R, S>;
    fn deref(&self) -> &Self::Target {
        self.shared
    }
}

impl<Make, C, O, R, S> AsyncFrame<'_, Make, C, O, R, S> {
    fn scoped(&self, limit: Duration) -> Option<Self> {
        let mut scope = self.fork();
        let scope_id = self.next_scope.get() + 1;
        self.next_scope.set(scope_id);
        let own = self.clock.now().checked_add(limit)?;
        let inherits = self.deadline.is_some_and(|parent| parent <= own);
        scope.deadline = Some(self.deadline.map_or(own, |parent| parent.min(own)));
        if !inherits {
            scope.observed = Some(Rc::new(Cell::new(None)));
            scope.owner = scope_id;
        }
        scope.scope_id = scope_id;
        Some(scope)
    }

    fn branch(&self, extra: bool) -> Self {
        let mut branch = self.fork();
        branch.hedge_launch = if extra {
            Some(Rc::new(Cell::new(true)))
        } else {
            self.hedge_launch.clone()
        };
        branch
    }

    fn fork(&self) -> Self {
        Self {
            shared: self.shared,
            deadline: self.deadline,
            observed: self.observed.clone(),
            hedge_launch: self.hedge_launch.clone(),
            owner: self.owner,
            scope_id: self.scope_id,
            barrier: self.barrier,
        }
    }

    fn with_barrier<'b>(
        &'b self,
        barrier: &'b DeadlineBarrier<'b>,
    ) -> AsyncFrame<'b, Make, C, O, R, S> {
        AsyncFrame {
            shared: self.shared,
            deadline: self.deadline,
            observed: self.observed.clone(),
            hedge_launch: self.hedge_launch.clone(),
            owner: self.owner,
            scope_id: self.scope_id,
            barrier: Some(barrier),
        }
    }

    async fn blocked(&self, starts_leaf: bool) -> bool {
        std::future::poll_fn(|cx| {
            Poll::Ready(
                self.interrupted.get()
                    || self.barrier.is_some_and(|barrier| barrier(cx, starts_leaf)),
            )
        })
        .await
    }

    fn observation(&self) -> &Cell<Option<u64>> {
        self.observed.as_deref().unwrap_or(&self.shared.observed)
    }
}

// Only policy recursion is boxed. Leaves (including empty pipelines) are
// concrete futures, and each policy edge is a heap boundary rather than an
// exponentially growing future type. Poll/callback code must remain bounded;
// as with sync execution, callers should not build unbounded policy depth.
async fn dispatch_async<'a, T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    policies: &'a [Policy<T, E>],
    index: usize,
    frame: &'a AsyncFrame<'a, Make, C, O, R, Sleep>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'b> FnMut(Classified<'b, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    if frame.cancellation.is_cancelled() || frame.interrupted.get() {
        return cancelled(frame.attempts.get());
    }
    if frame.blocked(false).await {
        // Internal interruption sentinel. The owning timeout produces and
        // classifies the terminal after this subtree has been dropped.
        return cancelled(frame.attempts.get());
    }
    let Some(policy) = policies.get(index) else {
        return leaf_async(frame).await;
    };
    Box::pin(async move {
        match policy {
            Policy::Retry(policy) => retry_async(policies, index, *policy, frame).await,
            Policy::Timeout(limit) => timeout_async(policies, index, *limit, frame).await,
            Policy::Breaker(breaker) => breaker_async(policies, index, breaker, frame).await,
            Policy::Bulkhead(bulkhead) => bulkhead_async(policies, index, bulkhead, frame).await,
            Policy::RateLimit(limiter) => limit_async(policies, index, limiter, frame).await,
            Policy::Hedge(hedge) => hedge_async(policies, index, *hedge, frame).await,
            Policy::Fallback(fallback) => fallback_async(policies, index, fallback, frame).await,
        }
    })
    .await
}

async fn leaf_async<T, E, Make, Fut, C, O, R, Sleep>(
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
{
    if frame.cancellation.is_cancelled() || frame.blocked(true).await {
        return cancelled(frame.attempts.get());
    }
    let attempt = next_attempt(&frame.attempts);
    let flag = flag_for_async(frame);
    let future = {
        let mut operation = frame.operation.borrow_mut();
        operation(&flag)
    };
    if frame
        .hedge_launch
        .as_ref()
        .is_some_and(|launch| launch.replace(false))
    {
        emit(
            &frame.observer,
            Event {
                outcome: OutcomeKind::Transition,
                attempt,
                reason: Reason::Hedge,
            },
        );
    }
    match future.await {
        Ok(value) => Outcome::Success { value, attempt },
        Err(error) => failure_or_cancel_async(frame, error, attempt),
    }
}

async fn retry_async<T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    policies: &[Policy<T, E>],
    index: usize,
    policy: RetryPolicy,
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    if !frame.idempotent {
        return rejected(
            &frame.classifier,
            Reason::NotIdempotent,
            frame.attempts.get(),
        );
    }
    let result = policy
        .run_async_with_checkpoint(
            || {
                let next = dispatch_async(policies, index + 1, frame);
                async move {
                    if frame.cancellation.is_cancelled() {
                        return Ok(cancelled(frame.attempts.get()));
                    }
                    let outcome = next.await;
                    split_retry_async(frame, outcome)
                }
            },
            |_| true,
            || frame.random.borrow_mut()(),
            |delay| sleep_and_note(frame, delay),
            |_, _| {},
            || {
                let mut yielded = false;
                std::future::poll_fn(move |cx| {
                    if yielded {
                        Poll::Ready(())
                    } else {
                        yielded = true;
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                })
            },
        )
        .await;
    fold_retry(result)
}

async fn timeout_async<T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    policies: &[Policy<T, E>],
    index: usize,
    limit: Duration,
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    let Some(scope) = frame.scoped(limit) else {
        return timeout_won(frame);
    };
    let sleeper = {
        let mut sleep = frame.sleep.borrow_mut();
        sleep(limit)
    };
    let sleeper = RefCell::new(Box::pin(sleeper));
    let armed = Cell::new(false);
    let fired = Cell::new(false);
    let poll_timer = |cx: &mut Context<'_>| {
        let expired = fired.get() || sleeper.borrow_mut().as_mut().poll(cx).is_ready();
        fired.set(expired);
        expired
    };
    // The inherited barrier is borrowed by this subtree only. Sampling it at
    // every new start also catches a timer made ready during an inner poll.
    let barrier = |cx: &mut Context<'_>, starts_leaf| {
        let inherited = frame.barrier.is_some_and(|parent| parent(cx, starts_leaf));
        let expired = armed.get() && poll_timer(cx);
        if starts_leaf {
            armed.set(true);
        }
        inherited || expired
    };
    let scope = scope.with_barrier(&barrier);
    let inner = dispatch_async(policies, index + 1, &scope);
    let timer = |cx: &mut Context<'_>, _| {
        armed.set(true);
        // Only this scope's timer may be claimed here. Ancestor barriers gate
        // starts but propagate to their owner before classification/fallback.
        poll_timer(cx)
    };
    let raced = race(inner, &timer, &scope.interrupted, &scope.scan_pending).await;
    match raced {
        Ok(outcome) if frame.interrupted.get() => outcome,
        Ok(outcome) => apply_sync_timeout_async(&scope, outcome),
        Err(()) => timeout_won(frame),
    }
}

async fn breaker_async<T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    policies: &[Policy<T, E>],
    index: usize,
    breaker: &CircuitBreaker,
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    match breaker.try_admit() {
        Err(_) => rejected(&frame.classifier, Reason::BreakerOpen, frame.attempts.get()),
        Ok(guard) => {
            if guard.transition().is_some() {
                emit_half_open_async(frame, frame.attempts.get());
            }
            let outcome = dispatch_async(policies, index + 1, frame).await;
            finish_breaker_async(guard, frame, outcome)
        }
    }
}

async fn bulkhead_async<T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    policies: &[Policy<T, E>],
    index: usize,
    bulkhead: &Bulkhead,
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    let acquisition = match frame.bulkhead_cancellation {
        Some(cancel) => bulkhead.acquire_async_with(cancel),
        None => bulkhead.acquire_async(),
    };
    let mut acquisition = pin!(acquisition);
    let admitted = std::future::poll_fn(|cx| {
        if frame.interrupted.get() || frame.barrier.is_some_and(|barrier| barrier(cx, false)) {
            return Poll::Ready(None);
        }
        acquisition.as_mut().poll(cx).map(Some)
    })
    .await;
    let Some(result) = admitted else {
        return cancelled(frame.attempts.get());
    };
    let Ok(_permit) = result else {
        return absent_async(frame);
    };
    dispatch_async(policies, index + 1, frame).await
}

async fn limit_async<T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    policies: &[Policy<T, E>],
    index: usize,
    limiter: &RateLimiter,
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    if !limiter.try_acquire() {
        return rejected(&frame.classifier, Reason::RateLimited, frame.attempts.get());
    }
    dispatch_async(policies, index + 1, frame).await
}

async fn fallback_async<T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    policies: &[Policy<T, E>],
    index: usize,
    fallback: &Fallback<T, E>,
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    let outcome = dispatch_async(policies, index + 1, frame).await;
    if frame.cancellation.is_cancelled()
        || frame.interrupted.get()
        || frame.blocked(false).await
        || frame.observation().get().is_some()
        || !handled(&frame.classifier, &outcome)
    {
        return outcome;
    }
    apply_fallback_async(fallback, frame, outcome.attempt())
}

async fn hedge_async<T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    policies: &[Policy<T, E>],
    index: usize,
    hedge: Hedge,
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    if !frame.idempotent {
        return rejected(
            &frame.classifier,
            Reason::NotIdempotent,
            frame.attempts.get(),
        );
    }
    race_hedges(policies, index, hedge, frame).await
}

async fn race_hedges<T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    policies: &[Policy<T, E>],
    index: usize,
    hedge: Hedge,
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
) -> Outcome<T, E>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    let mut primary = pin!(async {
        let branch = frame.branch(false);
        dispatch_async(policies, index + 1, &branch).await
    });
    let first = std::future::poll_fn(|cx| {
        if frame.hedge_budget.get() == 0 {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if frame.interrupted.get() || frame.barrier.is_some_and(|barrier| barrier(cx, false)) {
            return Poll::Ready((
                Poll::Ready(cancelled(frame.attempts.get())),
                Arc::new(PrimaryWake {
                    parent: cx.waker().clone(),
                    state: Mutex::new((false, None)),
                }),
            ));
        }
        frame.hedge_budget.set(frame.hedge_budget.get() - 1);
        let wake = Arc::new(PrimaryWake {
            parent: cx.waker().clone(),
            state: Mutex::new((false, None)),
        });
        let primary_waker = Waker::from(wake.clone());
        Poll::Ready((
            primary
                .as_mut()
                .poll(&mut Context::from_waker(&primary_waker)),
            wake,
        ))
    })
    .await;
    let (first, wake) = first;
    let primary_pending = first.is_pending();
    let mut last = match first {
        Poll::Ready(outcome) => {
            if stops_hedge(&frame.classifier, &outcome) || hedge.max == 1 {
                return outcome.with_attempts(frame.attempts.get());
            }
            Some(outcome)
        }
        Poll::Pending => None,
    };
    let mut started = 1_u32;
    let mut inflight = HedgeSet {
        attempts: Vec::new(),
        queue: None,
        active: 0,
        force_cursor: 0,
        scan_completed: false,
    };
    if primary_pending {
        std::future::poll_fn(|cx| {
            inflight.update_parent(cx.waker());
            Poll::Ready(())
        })
        .await;
        let queue = inflight.queue.as_ref().expect("initialized queue").clone();
        let attempt = HedgeAttempt::new(Box::pin(primary), 0, queue.clone());
        let mut state = crate::sync_util::lock(&wake.state);
        attempt.wake.ready.store(state.0, Ordering::Release);
        if state.0 {
            crate::sync_util::lock(&queue.ready).push_back(0);
        }
        state.1 = Some(attempt.wake.clone());
        drop(state);
        inflight.attempts.push(attempt);
        inflight.active = 1;
    }
    let mut waiting: Option<DelayFut<'_>> = None;
    let mut first_poll = true;
    std::future::poll_fn(|cx| {
        let skip_ready = std::mem::replace(&mut first_poll, false);
        poll_hedges(
            cx,
            policies,
            index,
            hedge,
            frame,
            &mut started,
            &mut inflight,
            &mut waiting,
            &mut last,
            skip_ready,
        )
    })
    .await
}

#[allow(clippy::too_many_arguments)]
fn poll_hedges<'a, T, E, Make, Fut, C, O, R, Sleep, SleepFut>(
    cx: &mut Context<'_>,
    policies: &'a [Policy<T, E>],
    index: usize,
    hedge: Hedge,
    frame: &'a AsyncFrame<'a, Make, C, O, R, Sleep>,
    started: &mut u32,
    inflight: &mut HedgeSet<'a, T, E>,
    waiting: &mut Option<DelayFut<'a>>,
    last: &mut Option<Outcome<T, E>>,
    skip_ready: bool,
) -> Poll<Outcome<T, E>>
where
    Make: FnMut(&CancelFlag<'_>) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: for<'b> FnMut(Classified<'b, E>) -> Class,
    O: FnMut(&Event),
    R: FnMut() -> u64,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()> + 'a,
{
    inflight.update_parent(cx.waker());
    if !skip_ready && let Some(outcome) = take_ready(cx, frame, inflight, last) {
        inflight.clear();
        *waiting = None;
        return Poll::Ready(outcome.with_attempts(frame.attempts.get()));
    }
    if hedge_interrupted(cx, frame) {
        // An ordinary drain (or the first-poll bypass) is not proof that
        // every started branch had its interruption success opportunity.
        if !inflight.scan_completed {
            frame.scan_pending.set(true);
            if let Some(outcome) = take_ready(cx, frame, inflight, last) {
                inflight.clear();
                *waiting = None;
                return Poll::Ready(outcome.with_attempts(frame.attempts.get()));
            }
        }
        if !inflight.scan_completed {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        inflight.clear();
        *waiting = None;
        return Poll::Ready(cancelled(frame.attempts.get()));
    }
    // Bound work and allocation per executor tick, including zero-delay timers.
    for _ in 0..32 {
        if *started >= hedge.max {
            break;
        }
        if frame.interrupted.get() || frame.barrier.is_some_and(|barrier| barrier(cx, false)) {
            break;
        }
        if frame.hedge_budget.get() == 0 {
            cx.waker().wake_by_ref();
            break;
        }
        if waiting.is_none() {
            *waiting = Some(Box::pin(frame.sleep.borrow_mut()(hedge.delay)));
        }
        let ready = waiting
            .as_mut()
            .is_some_and(|sleeper| sleeper.as_mut().poll(cx).is_ready());
        if !ready {
            break;
        }
        if frame.interrupted.get() || frame.barrier.is_some_and(|barrier| barrier(cx, false)) {
            break;
        }
        *waiting = None;
        frame.hedge_budget.set(frame.hedge_budget.get() - 1);
        *started += 1;
        let queue = inflight.queue.as_ref().expect("initialized queue").clone();
        let mut next = HedgeAttempt::new(
            Box::pin(async move {
                let branch = frame.branch(true);
                dispatch_async(policies, index + 1, &branch).await
            }),
            inflight.attempts.len(),
            queue,
        );
        // Do not re-poll already-Pending branches for each ready hedge timer.
        let result = next.poll(false);
        let interrupted = hedge_interrupted(cx, frame);
        match result {
            Poll::Ready(outcome)
                if matches!(outcome, Outcome::Success { .. })
                    || (!interrupted && stops_hedge(&frame.classifier, &outcome)) =>
            {
                drop(next);
                inflight.clear();
                return Poll::Ready(outcome.with_attempts(frame.attempts.get()));
            }
            Poll::Ready(outcome) => *last = Some(outcome),
            Poll::Pending => inflight.active += 1,
        }
        // Slots never move: notifications carry stable indices. Completed
        // slots retain no future, payload or branch-local deadline.
        inflight.attempts.push(next);
        if interrupted {
            // Cancellation or a timer may have fired inside this poll.
            // Preserve older branches for the bounded interruption scan.
            frame.scan_pending.set(true);
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
    }
    if inflight.active == 0 && *started >= hedge.max {
        Poll::Ready(
            last.take()
                .unwrap_or_else(|| {
                    rejected(
                        &frame.classifier,
                        Reason::NotIdempotent,
                        frame.attempts.get(),
                    )
                })
                .with_attempts(frame.attempts.get()),
        )
    } else {
        if *started < hedge.max && waiting.is_none() {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

fn hedge_interrupted(
    cx: &mut Context<'_>,
    frame: &AsyncFrame<'_, impl Sized, impl Sized, impl Sized, impl Sized, impl Sized>,
) -> bool {
    frame.cancellation.is_cancelled()
        || frame.interrupted.get()
        || frame.barrier.is_some_and(|barrier| barrier(cx, false))
}

fn take_ready<T, E, C>(
    cx: &mut Context<'_>,
    frame: &AsyncFrame<'_, impl Sized, C, impl Sized, impl Sized, impl Sized>,
    inflight: &mut HedgeSet<'_, T, E>,
    last: &mut Option<Outcome<T, E>>,
) -> Option<Outcome<T, E>>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    let queue = inflight.queue.as_ref().expect("initialized queue").clone();
    let force = frame.scan_pending.get() || hedge_interrupted(cx, frame);
    let count = if force {
        inflight.attempts.len()
    } else {
        crate::sync_util::lock(&queue.ready).len()
    };
    let offset = if force { inflight.force_cursor } else { 0 };
    let budget = count
        .saturating_sub(offset)
        .min(frame.hedge_poll_budget.get() as usize);
    frame
        .hedge_poll_budget
        .set(frame.hedge_poll_budget.get() - u32::try_from(budget).expect("budget is at most 32"));
    if count.saturating_sub(offset) > budget {
        cx.waker().wake_by_ref();
        if force {
            frame.scan_pending.set(true);
        }
    }
    for ordinal in 0..budget {
        let index = if force {
            offset + ordinal
        } else {
            let Some(index) = crate::sync_util::lock(&queue.ready).pop_front() else {
                break;
            };
            index
        };
        if index >= inflight.attempts.len() {
            continue;
        }
        let result = inflight.attempts[index].poll(force);
        let interrupted = !force && hedge_interrupted(cx, frame);
        match result {
            Poll::Ready(outcome) => {
                inflight.active -= 1;
                if !force && !matches!(outcome, Outcome::Success { .. }) && interrupted {
                    *last = Some(outcome);
                    frame.scan_pending.set(true);
                    cx.waker().wake_by_ref();
                    return None;
                }
                if matches!(outcome, Outcome::Success { .. })
                    || (!force && stops_hedge(&frame.classifier, &outcome))
                {
                    return Some(outcome);
                }
                *last = Some(outcome);
            }
            Poll::Pending if interrupted => {
                frame.scan_pending.set(true);
                cx.waker().wake_by_ref();
                return None;
            }
            Poll::Pending => {}
        }
    }
    if force {
        inflight.force_cursor += budget;
        inflight.scan_completed = inflight.force_cursor >= inflight.attempts.len();
    }
    None
}

fn sleep_and_note<Make, C, O, R, Sleep, SleepFut>(
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
    delay: Duration,
) -> SleepFut
where
    O: FnMut(&Event),
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
{
    emit(
        &frame.observer,
        Event {
            outcome: frame.last_kind.get(),
            attempt: frame.attempts.get(),
            reason: Reason::Retry,
        },
    );
    let mut sleep = frame.sleep.borrow_mut();
    sleep(delay)
}

async fn race<T, E, F>(
    inner: F,
    barrier: &dyn Fn(&mut Context<'_>, bool) -> bool,
    interrupted: &Cell<bool>,
    scan_pending: &Cell<bool>,
) -> Result<Outcome<T, E>, ()>
where
    F: Future<Output = Outcome<T, E>>,
{
    let mut inner = pin!(inner);
    let mut polled = false;
    std::future::poll_fn(|cx| {
        if interrupted.get() {
            // An ancestor already owns this interruption. Poll only started
            // work for its success opportunity; never claim our own timer.
            // The ancestor discards every non-success without classification.
            return inner.as_mut().poll(cx).map(Ok);
        }
        // A checkpoint elsewhere in a hedged tree must not prevent this
        // scope's first attempt from getting its ready-success opportunity.
        if polled && barrier(cx, true) {
            let _guard = Interrupt::new(interrupted);
            return Poll::Ready(match inner.as_mut().poll(cx) {
                Poll::Ready(output @ Outcome::Success { .. }) => Ok(output),
                Poll::Pending if scan_pending.get() => return Poll::Pending,
                _ => Err(()),
            });
        }
        polled = true;
        if let Poll::Ready(output) = inner.as_mut().poll(cx) {
            if matches!(output, Outcome::Success { .. } | Outcome::TimedOut { .. })
                || !barrier(cx, true)
            {
                return Poll::Ready(Ok(output));
            }
            return Poll::Ready(Err(()));
        }
        if barrier(cx, true) {
            let _guard = Interrupt::new(interrupted);
            if let Poll::Ready(output @ Outcome::Success { .. }) = inner.as_mut().poll(cx) {
                return Poll::Ready(Ok(output));
            }
            if scan_pending.get() {
                return Poll::Pending;
            }
            return Poll::Ready(Err(()));
        }
        Poll::Pending
    })
    .await
}

struct Interrupt<'a> {
    flag: &'a Cell<bool>,
    previous: bool,
}

impl<'a> Interrupt<'a> {
    fn new(flag: &'a Cell<bool>) -> Self {
        Self {
            flag,
            previous: flag.replace(true),
        }
    }
}

impl Drop for Interrupt<'_> {
    fn drop(&mut self) {
        self.flag.set(self.previous);
    }
}

fn finish_breaker<T, E, Make, C, O, R, S>(
    guard: BreakerPermit,
    frame: &SyncFrame<'_, Make, C, O, R, S>,
    outcome: Outcome<T, E>,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
{
    let counts = handled(&frame.classifier, &outcome);
    let transition = settle_breaker(guard, &outcome, counts);
    note_transition(&frame.observer, transition, outcome.attempt());
    outcome
}

fn finish_breaker_async<T, E, Make, C, O, R, Sleep>(
    guard: BreakerPermit,
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
    outcome: Outcome<T, E>,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
{
    let counts = handled(&frame.classifier, &outcome);
    let transition = settle_breaker(guard, &outcome, counts);
    note_transition(&frame.observer, transition, outcome.attempt());
    outcome
}

fn settle_breaker<T, E>(
    guard: BreakerPermit,
    outcome: &Outcome<T, E>,
    counts: bool,
) -> Option<Reason> {
    if matches!(outcome, Outcome::Success { .. }) {
        guard.success()
    } else if !matches!(outcome, Outcome::Cancelled { .. }) && counts {
        guard.failure()
    } else {
        guard.ignore();
        None
    }
}

fn note_transition<O: FnMut(&Event)>(
    observer: &RefCell<O>,
    transition: Option<Reason>,
    attempt: u32,
) {
    let Some(reason) = transition else {
        return;
    };
    let outcome = OutcomeKind::Transition;
    emit(
        observer,
        Event {
            outcome,
            attempt,
            reason,
        },
    );
}

fn apply_fallback<T, E, Make, C, O, R, S>(
    fallback: &Fallback<T, E>,
    frame: &SyncFrame<'_, Make, C, O, R, S>,
    attempt: u32,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
{
    let produced = (fallback.factory)();
    let outcome = map_factory(&frame.classifier, produced, attempt);
    emit(
        &frame.observer,
        Event {
            outcome: outcome.kind(),
            attempt,
            reason: Reason::Fallback,
        },
    );
    outcome
}

fn apply_fallback_async<T, E, Make, C, O, R, Sleep>(
    fallback: &Fallback<T, E>,
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
    attempt: u32,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
    O: FnMut(&Event),
{
    let produced = (fallback.factory)();
    let outcome = map_factory(&frame.classifier, produced, attempt);
    emit(
        &frame.observer,
        Event {
            outcome: outcome.kind(),
            attempt,
            reason: Reason::Fallback,
        },
    );
    outcome
}

fn map_factory<T, E, C>(
    classifier: &RefCell<C>,
    produced: Result<T, E>,
    attempt: u32,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    match produced {
        Ok(value) => Outcome::Success { value, attempt },
        Err(error) => {
            let class = classify(classifier, Classified::Failure(&error));
            Outcome::Failure {
                error,
                class,
                attempt,
            }
        }
    }
}

fn split_retry<T, E, Make, C, O, R, S>(
    frame: &SyncFrame<'_, Make, C, O, R, S>,
    outcome: Outcome<T, E>,
) -> Result<Outcome<T, E>, Outcome<T, E>>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    if frame.observation().get().is_none() && handled(&frame.classifier, &outcome) {
        frame.last_kind.set(outcome.kind());
        Err(outcome)
    } else {
        Ok(outcome)
    }
}

fn split_retry_async<T, E, Make, C, O, R, Sleep>(
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
    outcome: Outcome<T, E>,
) -> Result<Outcome<T, E>, Outcome<T, E>>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    if !frame.interrupted.get()
        && frame.observation().get().is_none()
        && handled(&frame.classifier, &outcome)
    {
        frame.last_kind.set(outcome.kind());
        Err(outcome)
    } else {
        Ok(outcome)
    }
}

fn fold_retry<T, E>(result: Result<Outcome<T, E>, Outcome<T, E>>) -> Outcome<T, E> {
    match result {
        Ok(outcome) | Err(outcome) => outcome,
    }
}

fn apply_sync_timeout<T, E, Make, C, O, R, S>(
    frame: &SyncFrame<'_, Make, C, O, R, S>,
    outcome: Outcome<T, E>,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    let noticed = frame.observation().get() == Some(frame.scope_id);
    let outcome = prefer_caller(frame.cancellation, outcome);
    if noticed && convertible(&outcome) {
        timed_out(&frame.classifier, outcome.attempt())
    } else {
        outcome
    }
}

fn apply_sync_timeout_async<T, E, C>(
    frame: &AsyncFrame<'_, impl Sized, C, impl Sized, impl Sized, impl Sized>,
    outcome: Outcome<T, E>,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    let noticed = frame.observation().get() == Some(frame.scope_id);
    let outcome = prefer_caller(frame.cancellation, outcome);
    if noticed && convertible(&outcome) {
        timed_out(&frame.classifier, outcome.attempt())
    } else {
        outcome
    }
}

fn timeout_won<T, E, C>(
    frame: &AsyncFrame<'_, impl Sized, C, impl Sized, impl Sized, impl Sized>,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    let attempt = frame.attempts.get();
    if frame.cancellation.is_cancelled() {
        cancelled(attempt)
    } else {
        timed_out(&frame.classifier, attempt)
    }
}

fn failure_or_cancel<T, E, Make, C, O, R, S>(
    frame: &SyncFrame<'_, Make, C, O, R, S>,
    error: E,
    attempt: u32,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    if frame.cancellation.is_cancelled() {
        return cancelled(attempt);
    }
    if frame.observation().get().is_some() {
        // Unclassified until the effective deadline owner is reached.
        return Outcome::TimedOut {
            class: Class::Unhandled,
            attempt,
        };
    }
    let class = classify(&frame.classifier, Classified::Failure(&error));
    Outcome::Failure {
        error,
        class,
        attempt,
    }
}

fn failure_or_cancel_async<T, E, Make, C, O, R, Sleep>(
    frame: &AsyncFrame<'_, Make, C, O, R, Sleep>,
    error: E,
    attempt: u32,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    if frame.cancellation.is_cancelled() {
        return cancelled(attempt);
    }
    if frame.observation().get().is_some() {
        return Outcome::TimedOut {
            class: Class::Unhandled,
            attempt,
        };
    }
    let class = classify(&frame.classifier, Classified::Failure(&error));
    Outcome::Failure {
        error,
        class,
        attempt,
    }
}

fn flag_for<'a, Make, C, O, R, S>(frame: &'a SyncFrame<'a, Make, C, O, R, S>) -> CancelFlag<'a> {
    CancelFlag::new(
        frame.deadline,
        frame.clock,
        frame.cancellation,
        frame.observation(),
        frame.owner,
    )
}

fn flag_for_async<'a, Make, C, O, R, Sleep>(
    frame: &'a AsyncFrame<'a, Make, C, O, R, Sleep>,
) -> CancelFlag<'a> {
    CancelFlag::new(
        frame.deadline,
        frame.clock,
        frame.cancellation,
        frame.observation(),
        frame.owner,
    )
}

fn absent<T, E, Make, C, O, R, S>(frame: &SyncFrame<'_, Make, C, O, R, S>) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    if frame.cancellation.is_cancelled() {
        cancelled(frame.attempts.get())
    } else {
        rejected(
            &frame.classifier,
            Reason::BulkheadFull,
            frame.attempts.get(),
        )
    }
}

fn absent_async<T, E, C>(
    frame: &AsyncFrame<'_, impl Sized, C, impl Sized, impl Sized, impl Sized>,
) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    if frame.cancellation.is_cancelled() {
        cancelled(frame.attempts.get())
    } else {
        rejected(
            &frame.classifier,
            Reason::BulkheadFull,
            frame.attempts.get(),
        )
    }
}

fn emit_half_open<O: FnMut(&Event)>(
    frame: &SyncFrame<'_, impl Sized, impl Sized, O, impl Sized, impl Sized>,
    attempt: u32,
) {
    emit(
        &frame.observer,
        Event {
            outcome: OutcomeKind::Transition,
            attempt,
            reason: Reason::BreakerHalfOpen,
        },
    );
}

fn emit_half_open_async<O: FnMut(&Event)>(
    frame: &AsyncFrame<'_, impl Sized, impl Sized, O, impl Sized, impl Sized>,
    attempt: u32,
) {
    emit(
        &frame.observer,
        Event {
            outcome: OutcomeKind::Transition,
            attempt,
            reason: Reason::BreakerHalfOpen,
        },
    );
}

fn handled<T, E, C>(_classifier: &RefCell<C>, outcome: &Outcome<T, E>) -> bool
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    match outcome {
        Outcome::Success { .. } | Outcome::Cancelled { .. } => false,
        Outcome::Failure { class, .. }
        | Outcome::TimedOut { class, .. }
        | Outcome::Rejected { class, .. } => *class == Class::Handled,
    }
}

fn stops_hedge<T, E, C>(_classifier: &RefCell<C>, outcome: &Outcome<T, E>) -> bool
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    match outcome {
        Outcome::Failure {
            class: Class::Handled,
            ..
        } => false,
        Outcome::TimedOut { class, .. } => *class != Class::Handled,
        Outcome::Success { .. }
        | Outcome::Cancelled { .. }
        | Outcome::Rejected { .. }
        | Outcome::Failure { .. } => true,
    }
}

fn classify<E, C>(classifier: &RefCell<C>, item: Classified<'_, E>) -> Class
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    let mut guard = classifier.borrow_mut();
    guard(item)
}

fn emit<O: FnMut(&Event)>(observer: &RefCell<O>, event: Event) {
    let mut guard = observer.borrow_mut();
    let _ = catch_unwind(AssertUnwindSafe(|| guard(&event)));
}

fn emit_direct<O: FnMut(&Event)>(observer: &mut O, event: Event) {
    let _ = catch_unwind(AssertUnwindSafe(|| observer(&event)));
}

fn prefer_caller<T, E>(cancellation: &Cancellation, outcome: Outcome<T, E>) -> Outcome<T, E> {
    if cancellation.is_cancelled() && convertible(&outcome) {
        cancelled(outcome.attempt())
    } else {
        outcome
    }
}

fn convertible<T, E>(outcome: &Outcome<T, E>) -> bool {
    !matches!(outcome, Outcome::Success { .. } | Outcome::Cancelled { .. })
}

fn next_attempt(attempts: &Cell<u32>) -> u32 {
    let attempt = attempts.get().saturating_add(1);
    attempts.set(attempt);
    attempt
}

const fn cancelled<T, E>(attempt: u32) -> Outcome<T, E> {
    Outcome::Cancelled { attempt }
}

fn rejected<T, E, C>(classifier: &RefCell<C>, reason: Reason, attempt: u32) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    let class = classify(classifier, Classified::Rejected(reason));
    Outcome::Rejected {
        reason,
        attempt,
        class,
    }
}

fn timed_out<T, E, C>(classifier: &RefCell<C>, attempt: u32) -> Outcome<T, E>
where
    C: for<'a> FnMut(Classified<'a, E>) -> Class,
{
    let class = classify(classifier, Classified::TimedOut);
    Outcome::TimedOut { attempt, class }
}
