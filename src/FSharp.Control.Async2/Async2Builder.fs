namespace Microsoft.FSharp.Control

open System
open System.Runtime.CompilerServices
open System.ComponentModel
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open System.Collections.Generic
open Microsoft.FSharp.Core.CompilerServices
open System.Runtime.ExceptionServices

module AwaitableHelpers =

    /// A structure that looks like an Awaiter
    type Awaiter<'Awaiter, 'TResult
        when 'Awaiter :> ICriticalNotifyCompletion
        and 'Awaiter: (member get_IsCompleted: unit -> bool)
        and 'Awaiter: (member GetResult: unit -> 'TResult)> = 'Awaiter

    type Awaitable<'Awaitable, 'Awaiter, 'TResult
        when 'Awaitable: (member GetAwaiter: unit -> Awaiter<'Awaiter, 'TResult>)> = 'Awaitable

    type CancellableAwaitable<'Awaitable, 'Awaiter, 'TResult
        when 'Awaitable: (member GetAwaiter: unit -> Awaiter<'Awaiter, 'TResult>)> =
        CancellationToken -> 'Awaitable

    /// True when this thread has no SynchronizationContext and the default TaskScheduler, so an await captures
    /// nothing.
    let hasNoContext () =
        isNull SynchronizationContext.Current
        && obj.ReferenceEquals(TaskScheduler.Current, TaskScheduler.Default)

    module Awaiter =
        let inline isCompleted (awaiter: Awaiter<_, _>) = awaiter.get_IsCompleted ()
        let inline getResult (awaiter: Awaiter<_, _>) = awaiter.GetResult()

        /// Waits for `awaiter` to complete and returns its result. Only runtime-async code can call it.
        let inline await (awaiter: Awaiter<_, _>) =
            if not (isCompleted awaiter) then
                AsyncHelpers.UnsafeAwaitAwaiter awaiter

            getResult awaiter

    module Awaitable =
        let inline getAwaiter (awaitable: Awaitable<_, _, _>) = awaitable.GetAwaiter()

open AwaitableHelpers

/// Builder plumbing: receives the failure that leaves a source, with the trace of its throw, so the frames that the
/// failure reaches next rethrow it with that trace. See `ExceptionCache`.
[<EditorBrowsable(EditorBrowsableState.Never)>]
type IFailureSink =
    abstract Report: failure: ExceptionDispatchInfo -> unit

/// The state of one start from user code, shared by every start nested in it. Its frames can run on any thread, so
/// they carry it in their context.
[<NoEquality; NoComparison; EditorBrowsable(EditorBrowsableState.Never)>]
type Async2Start =
    internal
        {
            CancellationToken: CancellationToken

            /// The failure that propagates through the frames of this start, with the trace of its throw. The frames
            /// of one start run one after another, and the completion of a frame's task orders its write before the
            /// read of the parent that awaits it, also when the parent resumes on another thread.
            mutable Failure: ExceptionDispatchInfo option

            /// The managed thread id of the thread that runs the synchronous part of this start, with its trampoline
            /// further down the stack, or 0 once the synchronous part has returned. Other threads read it, so it is
            /// one word.
            mutable TrampolineThread: int

            /// The continuations that nested starts bounced to the trampoline, created at the first bounce. Only the
            /// trampoline thread touches it.
            mutable TrampolineQueue: Queue<Action> option
        }

    static member Create cancellationToken : Async2Start =
        {
            CancellationToken = cancellationToken
            Failure = None
            TrampolineThread = 0
            TrampolineQueue = None
        }

    interface IFailureSink with
        member this.Report failure =
            // The same failure crosses many frames, so do not allocate at each of them.
            match this.Failure with
            | Some current when obj.ReferenceEquals(current, failure) -> ()
            | _ -> this.Failure <- Some failure

type Async2Invocation<'R> = Async2Context<'R> -> Task<'R>

/// A computation that a frame of a tail-call chain hands over, with the flow state of that frame, in which the
/// computation has to start.
and [<Struct; NoEquality; NoComparison>] internal Handover<'R> =
    {
        Invocation: Async2Invocation<'R>

        /// The execution context of the frame, captured with flow enabled.
        Context: ExecutionContext

        /// True when the frame suppressed the flow of its execution context.
        FlowSuppressed: bool

        /// The SynchronizationContext of the frame.
        SynchronizationContext: SynchronizationContext
    }

/// The chain of computations that frames hand over with a final `return!`.
and [<NoEquality; NoComparison; EditorBrowsable(EditorBrowsableState.Never)>] TailChain<'R> =
    internal
        {
            mutable Next: Handover<'R> voption
        }

/// The context of a frame: the start it belongs to and, when the frame runs in a tail-call chain, the chain.
and [<Struct; NoEquality; NoComparison; EditorBrowsable(EditorBrowsableState.Never)>] Async2Context<'R> =
    {
        Start: Async2Start
        Chain: TailChain<'R> option
    }

    /// The token of the start. Every start nested in it runs with the same token.
    member ctx.CancellationToken = ctx.Start.CancellationToken

/// The trampoline of a start covers only its synchronous part: from the start until it completes or first suspends,
/// on the thread that made the start. It sits at the bottom of that stack, below the frames that run inline. A nested
/// start that bounces because the stack runs low queues its continuation there, and the trampoline runs it when the
/// synchronous part returns. The parents of a bounced start resume from the trampoline as well (see `resumeAfter`).
/// So a computation that never suspends completes on the calling thread, before the start returns, like FSharp.Core
/// async, also under a SynchronizationContext.
///
/// After the start suspends, its frames resume wherever the awaited operation completes them, and the computation has
/// no thread to stay on. A bounce then goes to the thread pool instead (see `Async2Start.start`).
module internal Trampoline =
    /// True while the synchronous part of `start` runs on this thread, with the trampoline further down the stack.
    let isRunningHere (start: Async2Start) =
        Volatile.Read(&start.TrampolineThread) = Environment.CurrentManagedThreadId

    /// Queues a continuation on the trampoline of `start`. Only the trampoline thread calls it.
    let enqueue (start: Async2Start) (continuation: Action) =
        match start.TrampolineQueue with
        | Some queue -> queue.Enqueue continuation
        | None ->
            let queue = Queue<Action>()
            queue.Enqueue continuation
            start.TrampolineQueue <- Some queue

    /// Runs `synchronousPart` of the new `start` on this thread with the trampoline below it, then runs every
    /// continuation queued meanwhile. Queued continuations never throw.
    let inline runSynchronousPart (start: Async2Start) ([<InlineIfLambda>] synchronousPart: unit -> 'T) =
        start.TrampolineThread <- Environment.CurrentManagedThreadId

        try
            synchronousPart ()
        finally
            try
                match start.TrampolineQueue with
                | Some queue ->
                    while queue.Count > 0 do
                        queue.Dequeue().Invoke()
                | None -> ()
            finally
                Volatile.Write(&start.TrampolineThread, 0)

    /// A nested start runs inline unless the stack runs low, so a bounce happens only where running inline would
    /// overflow.
    let hasStackRoom () = RuntimeHelpers.TryEnsureSufficientExecutionStack()

    /// A bounced child is incomplete when its parent awaits it, so the parent's await captures the current
    /// SynchronizationContext or TaskScheduler and resumes through it.
    ///
    /// A child bounced to the trampoline completes on the same thread, under the same SynchronizationContext, and an
    /// await resumes inline when the context it captured is current where the awaited task completes. So the
    /// trampoline can bounce under a SynchronizationContext. A non-default TaskScheduler decides itself whether the
    /// resumption may run inline, and one that refuses queues it, which a blocked scheduler never runs. There nested
    /// starts run inline.
    let canBounceToTrampoline () =
        obj.ReferenceEquals(TaskScheduler.Current, TaskScheduler.Default)

    /// A child bounced to the thread pool completes on another thread, so under either a SynchronizationContext or
    /// a non-default TaskScheduler the parent's resumption is posted there, which a blocked context never runs.
    let canBounceToThreadPool () = hasNoContext ()

    /// Resumes a frame of `start`: from the trampoline while it runs on this thread, else at once.
    let private resumeFrame (start: Async2Start) (resume: Action) =
        if isRunningHere start then
            enqueue start resume
        else
            resume.Invoke()

    /// Resumes a parent frame when its child `task` completes. A child completes inside the resumption of its own
    /// frames, so when a deep chain of suspended frames unwinds, each parent would resume inside its child's
    /// completion, and the unwinding would take as much stack as the descent.
    ///
    /// During the synchronous part of `start`, a child of the start is pending only because it bounced, and it
    /// completes from the trampoline. Its parent then resumes from the trampoline too, so the unwinding runs one frame
    /// per queued continuation on a shallow stack and stays on this thread. Checking the stack first would not do:
    /// task continuations run the same check before this one, and on a low stack they post the resumption to the
    /// SynchronizationContext or the thread pool themselves.
    ///
    /// Otherwise the task's own awaiter resumes the parent, which captures the SynchronizationContext or TaskScheduler
    /// as any await does.
    let resumeAfter (start: Async2Start) (task: Task) (resume: Action) =
        task.GetAwaiter().UnsafeOnCompleted(fun () -> resumeFrame start resume)

    /// Resumes a tail-call chain when its frame `task` completes, on the thread where the frame completes. An await
    /// without a captured context does not resume inline on a thread that has a SynchronizationContext: it queues the
    /// resumption to the thread pool. A continuation that runs synchronously on the default scheduler runs inline
    /// there. During the synchronous part of `start`, the chain resumes from the trampoline, as in `resumeAfter`.
    let resumeChainAfter (start: Async2Start) (task: Task) (resume: Action) =
        task.ContinueWith(
            (fun (_: Task) -> resumeFrame start resume),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        )
        |> ignore

/// The awaiter that a tail-call chain of `start` waits on for an incomplete frame `task` under a
/// SynchronizationContext or a non-default TaskScheduler. See `Trampoline.resumeChainAfter`.
[<Struct; NoEquality; NoComparison>]
type internal ChainFrameAwaiter(start: Async2Start, task: Task) =
    member _.IsCompleted = task.IsCompleted
    member _.GetResult() = ()

    interface ICriticalNotifyCompletion with
        member _.OnCompleted resume = Trampoline.resumeChainAfter start task resume
        member _.UnsafeOnCompleted resume = Trampoline.resumeChainAfter start task resume

/// Builder plumbing: the awaiter a frame of `start` waits on for an incomplete child `task` during the synchronous
/// part of the start. See `Trampoline.resumeAfter`.
[<Struct; NoEquality; NoComparison; EditorBrowsable(EditorBrowsableState.Never)>]
type ChildAwaiter(start: Async2Start, task: Task) =
    /// True during the synchronous part of `start` on this thread. Only then can the trampoline resume the parent.
    /// Otherwise it never runs again for this start, and the task's own awaiter resumes the parent the same way and
    /// costs less.
    static member IsNeeded(start: Async2Start) = Trampoline.isRunningHere start

    /// Waits in a frame of `start` until its incomplete child `task` completes: through this awaiter when it is
    /// needed, else through the task's own awaiter. The wait does not read the result. Only runtime-async code can
    /// call it.
    static member inline Await(start: Async2Start, task: Task<'T>) =
        if ChildAwaiter.IsNeeded start then
            AsyncHelpers.UnsafeAwaitAwaiter(ChildAwaiter(start, task))
        else
            AsyncHelpers.UnsafeAwaitAwaiter(task.GetAwaiter())

    member _.IsCompleted = task.IsCompleted
    member _.GetResult() = ()

    interface ICriticalNotifyCompletion with
        member _.OnCompleted resume = Trampoline.resumeAfter start task resume
        member _.UnsafeOnCompleted resume = Trampoline.resumeAfter start task resume

/// Keeps the stack trace of a failure short while it propagates through many frames. Each frame that awaits a failed
/// task rethrows the failure. If it captured the trace each time, the trace would grow by one section at each frame,
/// and the cost of a deep failure would grow with the square of the depth.
module ExceptionCache =

    /// The failure to rethrow for `error`: `cached` when it holds the same object, else a new capture.
    let failureOf (cached: ExceptionDispatchInfo option) (error: exn) =
        match cached with
        | Some failure when obj.ReferenceEquals(failure.SourceException, error) -> failure
        | _ -> ExceptionDispatchInfo.Capture error

    /// The exception of `task`, which failed or was cancelled.
    let errorOf (task: Task) : exn =
        match task.Exception with
        | null ->
            // Cancelled: only the awaiter can produce the OperationCanceledException the task holds.
            try
                task.GetAwaiter().GetResult()
                Unchecked.defaultof<_>
            with error ->
                error
        | failure -> failure.InnerExceptions[0]

    /// Reports `failure` to `sink`, if there is one, and rethrows it with the trace of its throw.
    [<StackTraceHidden>]
    let rethrowTo (sink: IFailureSink | null) (failure: ExceptionDispatchInfo) : 'T =
        match sink with
        | null -> ()
        | sink -> sink.Report failure

        failure.Throw()
        Unchecked.defaultof<_>

    /// Rethrows the failure of `task`, a child of a frame of `start`, in that frame. When it is the failure that
    /// propagates through the start, it is rethrown with the trace of its throw. A user handler that rethrows the same
    /// object propagates the failure. Any other failure is a new throw: from user code, from a foreign awaiter, or a
    /// throw after a handler handled the failure. Its trace is captured here, and it becomes the failure that
    /// propagates.
    [<StackTraceHidden; MethodImpl(MethodImplOptions.NoInlining)>]
    let rethrowChild (start: Async2Start) (task: Task<'T>) : 'T =
        errorOf task |> failureOf start.Failure |> rethrowTo start

    /// Rethrows the failure of `task`, the task of the whole start `child`, in a frame that does not belong to `child`.
    [<StackTraceHidden; MethodImpl(MethodImplOptions.NoInlining)>]
    let rethrowStart (child: Async2Start) (sink: IFailureSink | null) (task: Task<'T>) : 'T =
        errorOf task |> failureOf child.Failure |> rethrowTo sink

    /// For a failure that a user handler handled. A later throw of the same object is then a new throw.
    let handled (start: Async2Start) = start.Failure <- None

    // The awaits below never throw while they wait: awaiting a faulted task directly would throw once in the awaiter,
    // again where the suspended frame resumes, and a third time here, so a failure crossing one frame would cost three
    // throws instead of one. `UnsafeAwaitAwaiter` only waits for completion and never calls `GetResult`; unlike
    // awaiting a `ConfigureAwait(SuppressThrowing)` awaitable, it allocates nothing beyond what `Await` does. The
    // failure path is a call, so that each `let!` adds little code to the frame.

    /// Awaits `task`, a child of a frame of `start`, in that frame.
    let inline await (start: Async2Start) (task: Task<'T>) : 'T =
        if not task.IsCompleted then
            ChildAwaiter.Await(start, task)

        if task.IsCompletedSuccessfully then
            task.Result
        else
            rethrowChild start task

    /// Awaits `task`, the task of the whole start `child`, in a frame that does not belong to `child`.
    let inline awaitStart (child: Async2Start) (sink: IFailureSink | null) (task: Task<'T>) : 'T =
        if not task.IsCompleted then
            AsyncHelpers.UnsafeAwaitAwaiter(task.GetAwaiter())

        if task.IsCompletedSuccessfully then
            task.Result
        else
            rethrowStart child sink task

module internal ExecutionContext =
    /// Makes `context` the execution context of this thread. When it is already current, nothing is restored.
    let switchTo (context: ExecutionContext) =
        if not (obj.ReferenceEquals(context, ExecutionContext.Capture())) then
            ExecutionContext.Restore context

    /// Captures the execution context of this thread, also while its flow is suppressed, when `Capture` returns
    /// null. The flow is then enabled for the capture only.
    let captureWithFlow (suppressed: bool) =
        if suppressed then
            ExecutionContext.RestoreFlow()
            let context = ExecutionContext.Capture()
            ExecutionContext.SuppressFlow() |> ignore
            context
        else
            ExecutionContext.Capture()

/// Runs a tail-call chain: the computation of the final `return!` that started the chain, then each computation that
/// a frame of the chain hands over with its own final `return!`. A handing frame finishes before its callee starts,
/// so the chain runs on a stack and in memory that do not grow with its length.
module TailChain =

    /// Builder plumbing: hands over the computation that runs after the calling frame finishes. Finishing reverts the
    /// execution context and the SynchronizationContext of the frame, so the handover keeps them, with the
    /// suppression of the flow, for the callee.
    let handOver (chain: TailChain<'R>) (invocation: Async2Invocation<'R>) =
        let suppressed = ExecutionContext.IsFlowSuppressed()

        chain.Next <-
            ValueSome
                {
                    Invocation = invocation
                    Context = ExecutionContext.captureWithFlow suppressed
                    FlowSuppressed = suppressed
                    SynchronizationContext = SynchronizationContext.Current
                }

    /// Makes the flow state of `handover` the state of this thread, as it was in the frame that handed over.
    let private apply (handover: Handover<'R>) =
        ExecutionContext.switchTo handover.Context

        if handover.FlowSuppressed && not (ExecutionContext.IsFlowSuppressed()) then
            ExecutionContext.SuppressFlow() |> ignore

        if not (obj.ReferenceEquals(SynchronizationContext.Current, handover.SynchronizationContext)) then
            SynchronizationContext.SetSynchronizationContext handover.SynchronizationContext

    /// Waits for the incomplete frame `task` of a chain of `start`. The wait does not capture the
    /// SynchronizationContext or TaskScheduler: the chain resumes on the thread where the frame completes. A frame
    /// that hands over finishes where its final `return!` runs, so the callee starts there, as it does without the
    /// tail call.
    ///
    /// With no context, the task's own awaiter costs less than a continuation task. That awaiter does not resume
    /// inline on a thread that has a SynchronizationContext, so the callee of a frame that moved to such a thread
    /// starts on the thread pool.
    let inline private awaitFrame (start: Async2Start) (task: Task<'R>) =
        if hasNoContext () then
            ChildAwaiter.Await(start, task)
        else
            AsyncHelpers.UnsafeAwaitAwaiter(ChainFrameAwaiter(start, task))

    /// Builder plumbing: runs the chain from `first` and returns the outcome of its last frame. It waits for each
    /// frame that suspends (see `awaitFrame`). When it returns or suspends, runtime async restores the execution
    /// context and the SynchronizationContext of the caller, and the frame that started the chain resumes through its
    /// own context. The frames of the chain hand over computations of the same result type `'R` as `first`.
    let run (start: Async2Start) (first: Async2Invocation<'R>) : Task<'R> =
        __runtimeAsyncReturn (
            let chain = { Next = ValueNone }
            let ctx = { Start = start; Chain = Some chain }
            let mutable task = first ctx
            let mutable running = true

            while running do
                if not task.IsCompleted then
                    awaitFrame start task

                match chain.Next with
                | ValueSome handover when task.IsCompletedSuccessfully ->
                    chain.Next <- ValueNone
                    apply handover
                    task <- handover.Invocation ctx
                | _ ->
                    // The frame returned a value or failed: the chain is complete.
                    running <- false

            ExceptionCache.await start task
        )

module internal Async2Start =

    /// Runs `invocation` as a frame of `start` outside a tail-call chain.
    let inline private invoke (start: Async2Start) (invocation: Async2Invocation<'T>) =
        invocation { Start = start; Chain = None }

    /// Suspends the frame that awaits it and queues the continuation of that frame on the trampoline of `start`, so
    /// the trampoline resumes it on a shallow stack. Runtime async does not capture a SynchronizationContext for an
    /// awaiter of its own kind, so the trampoline resumes the frame inline under one too.
    [<Struct; NoEquality; NoComparison>]
    type private BounceAwaiter(start: Async2Start) =
        member _.IsCompleted = false
        member _.GetResult() = ()

        interface ICriticalNotifyCompletion with
            member _.OnCompleted continuation = Trampoline.enqueue start continuation
            member _.UnsafeOnCompleted continuation = Trampoline.enqueue start continuation

    /// Starts a nested computation that is too deep to run inline, during the synchronous part of `start`: this frame
    /// suspends at once and resumes from the trampoline, where it runs the computation. The parent awaits the task of
    /// this frame.
    let private bounceToTrampoline (start: Async2Start) (invocation: Async2Invocation<'T>) : Task<'T> =
        __runtimeAsyncReturn (
            AsyncHelpers.UnsafeAwaitAwaiter(BounceAwaiter start)
            invoke start invocation |> ExceptionCache.await start
        )

    /// Starts a nested computation that is too deep to run inline, after `start` suspended: on a thread pool thread,
    /// which has an empty stack. `Task.Run` flows the execution context into the computation, and the parent resumes
    /// when it completes.
    let private bounceToThreadPool (start: Async2Start) (invocation: Async2Invocation<'T>) =
        Task.Run<'T>(fun () -> invoke start invocation)

    /// Runs `invocation` as the first frame of the new `start`, and its synchronous part on this thread with a
    /// trampoline below it, so the caller observes all synchronous progress.
    let private run (start: Async2Start) (invocation: Async2Invocation<'T>) =
        Trampoline.runSynchronousPart start (fun () -> invoke start invocation)

    /// Starts with a new start state.
    let startIsolated (invocation: Async2Invocation<'T>) cancellationToken =
        run (Async2Start.Create cancellationToken) invocation

    /// Runs the new `start`, like `startIsolated`, for a frame of another start that awaits it. On a low stack the
    /// computation starts on a thread pool thread, which has an empty stack. The trampoline of the other start is
    /// not reachable here, so a synchronous computation can then complete on another thread. Where the thread pool
    /// could leave the resumption of the caller to a blocked context (see `Trampoline.canBounceToThreadPool`), it runs
    /// inline even on a low stack.
    let startAwaited (start: Async2Start) (invocation: Async2Invocation<'T>) =
        if Trampoline.hasStackRoom () || not (Trampoline.canBounceToThreadPool ()) then
            run start invocation
        else
            Task.Run<'T>(fun () -> run start invocation)

    /// A start nested in another one, which awaits it. It runs inline when the stack has room. On a low stack it
    /// bounces: to the trampoline during the synchronous part of its start, which keeps it on the calling thread, and
    /// to the thread pool after the start suspended, when the computation already left the calling thread or no
    /// longer runs above the trampoline. Where a bounce could leave its parent's resumption to a blocked context
    /// (see `Trampoline.canBounceToTrampoline` and `canBounceToThreadPool`), it runs inline even on a low stack.
    let start (start: Async2Start) (invocation: Async2Invocation<'T>) =
        if Trampoline.hasStackRoom () then
            invoke start invocation
        elif Trampoline.isRunningHere start then
            if Trampoline.canBounceToTrampoline () then
                bounceToTrampoline start invocation
            else
                invoke start invocation
        elif Trampoline.canBounceToThreadPool () then
            bounceToThreadPool start invocation
        else
            invoke start invocation

/// Bound with `let!` in `async2` or `asyncSeq2` to read the token the computation was started with,
/// without starting another computation the way `Async2.CancellationToken` does.
[<Struct; NoEquality; NoComparison>]
type CurrentCancellationToken = CurrentCancellationToken

module Async2BuilderSources =

    /// What a source gets from the code that runs it.
    [<Struct; NoEquality; NoComparison; EditorBrowsable(EditorBrowsableState.Never)>]
    type SourceContext =
        {
            CancellationToken: CancellationToken

            /// Receives the cached failure of the source, or null where nothing caches failures.
            Failures: IFailureSink | null
        }

        /// For builders that do not cache failures.
        static member inline OfToken cancellationToken : SourceContext =
            {
                CancellationToken = cancellationToken
                Failures = null
            }

    type Source<'T> = delegate of SourceContext -> 'T

    /// The awaiter is taken at once, so a hot awaitable keeps running while the sources merged with it start.
    let inline ofAwaitable awaitable =
        let awaiter = Awaitable.getAwaiter awaitable
        Source(fun _ -> Awaiter.await awaiter)

    let inline ofCancellableAwaitable cancellableAwaitable =
        Source(fun context -> cancellableAwaitable context.CancellationToken |> Awaitable.getAwaiter |> Awaiter.await)

    /// Builder plumbing: the scope of operations that run at the same time: the operands of `and!`, or the computations
    /// of `Async2.Parallel` and `Async2.Choice`. They run with its token, which is linked to the token of the start. The
    /// first outcome that settles the scope cancels it, and with it the other operations. That is the first failure and,
    /// for `Choice`, also the first result.
    [<Sealed; EditorBrowsable(EditorBrowsableState.Never)>]
    type ConcurrentScope private () =
        inherit CancellationTokenSource()

        static let cancelScope = Action<obj>(fun scope -> (scope :?> ConcurrentScope).CancelFromParent())

        let mutable registration = Unchecked.defaultof<CancellationTokenRegistration>

        /// Null until the scope is settled. A failure is an `ExceptionDispatchInfo`, with the trace of its throw.
        let mutable outcome: objnull = null

        /// The parties that release the scope: the code that created it, the watcher of a pending operand, and a
        /// cancellation that continues on the thread pool. The last one disposes the scope, so no party cancels a
        /// disposed scope.
        let mutable owners = 1

        static member Create(parent: CancellationToken) =
            let scope = new ConcurrentScope()

            if parent.CanBeCanceled then
                // A parent that is already cancelled cancels the scope here.
                scope.Link parent

            scope

        member private this.Link(parent: CancellationToken) =
            registration <- parent.UnsafeRegister(cancelScope, this)

        /// Adds an owner, unless the last one already released the scope.
        member private this.TryAddOwner() =
            let current = Volatile.Read &owners

            if current = 0 then false
            elif Interlocked.CompareExchange(&owners, current + 1, current) = current then true
            else this.TryAddOwner()

        member this.Release() =
            if Interlocked.Decrement &owners = 0 then
                // This waits for a parent callback that runs on another thread, so the callback never cancels a
                // disposed scope.
                registration.Dispose()
                this.Dispose()

        /// Cancels the scope. An exception from a cancellation callback is ignored: all callbacks ran, no caller can
        /// receive it on every path, and it would hide the outcome of the scope or end the process.
        member private this.CancelQuietly() =
            try
                this.Cancel()
            with _ ->
                ()

        /// Cancels the scope when its parent is cancelled. In a chain of nested scopes, each scope is the parent of the
        /// next one, so the cancellation goes one call deeper at each level. On a low stack it continues on the thread
        /// pool.
        member private this.CancelFromParent() =
            if Trampoline.hasStackRoom () then
                this.Cancel()
            elif this.TryAddOwner() then
                ThreadPool.UnsafeQueueUserWorkItem(
                    (fun (scope: ConcurrentScope) ->
                        scope.CancelQuietly()
                        scope.Release()),
                    this,
                    false
                )
                |> ignore

        /// Settles the scope with `value`, unless it is settled, and cancels the other operations.
        member this.Settle(value: obj) =
            if isNull (Interlocked.CompareExchange(&outcome, value, null)) then
                this.CancelQuietly()

        /// Settles the scope with the failure `error` of an operation that did not report it.
        member this.Fail(error: exn) =
            if isNull (Volatile.Read &outcome) then
                this.Settle(ExceptionDispatchInfo.Capture error)

        interface IFailureSink with
            member this.Report failure = this.Settle failure

        member private this.Completed(operand: Task) =
            if not operand.IsCompletedSuccessfully then
                // This also observes the failure, so it does not reach TaskScheduler.UnobservedTaskException.
                this.Fail(ExceptionCache.errorOf operand)

        /// Settles the scope as soon as `operand` fails, while the code that created the scope runs another operand.
        member this.Watch(operand: Task) =
            if operand.IsCompleted then
                this.Completed operand
            else
                // The parent can cancel the scope on another thread at the same time.
                Interlocked.Increment &owners |> ignore

                operand
                    .GetAwaiter()
                    .UnsafeOnCompleted(fun () ->
                        this.Completed operand
                        this.Release())

        /// The outcome after all operations completed, or null. Rethrows a failure and reports it to `sink`.
        [<StackTraceHidden>]
        member _.GetOutcome(sink: IFailureSink | null) : objnull =
            match outcome with
            | :? ExceptionDispatchInfo as failure -> ExceptionCache.rethrowTo sink failure
            | outcome -> outcome

        /// The result of the watched and completed `operand`, after all operations completed. Rethrows the failure of
        /// the scope and reports it to `sink`.
        [<StackTraceHidden>]
        member this.GetResult(operand: Task<'T>, sink: IFailureSink | null) : 'T =
            // The watcher can run after the code that waited for the operand.
            this.Completed operand
            this.GetOutcome sink |> ignore
            operand.Result

    /// Runs the operands of `and!` in a `ConcurrentScope`, with the failure rules of `Async.Parallel`:
    ///
    /// - `left` starts as a task that runs until it first suspends. Then `right` runs, and the merge waits for `left`.
    ///   So the operands start from left to right. F# nests three or more operands from the right, so they also start
    ///   in their source order.
    /// - The first operand that fails cancels the other one. The merge always waits for both operands, so no work of
    ///   the `and!` continues after it, and then it rethrows the first failure.
    /// - When `left` fails before `right` starts, `right` still runs, with a cancelled token. A cold computation stops
    ///   at its first check. A hot task already runs, so the merge has to wait for it.
    ///
    /// The operands run in starts of their own, so each has its own `ExceptionCache`. An operand reports its cached
    /// failure to the scope, and the scope reports it to the start of the merge. Otherwise the trace would grow at each
    /// level of nested `and!`.
    let inline merge ([<InlineIfLambda>] left: Source<'A>) ([<InlineIfLambda>] right: Source<'B>) =
        Source(fun context ->
            let scope = ConcurrentScope.Create context.CancellationToken

            try
                let operandContext =
                    {
                        CancellationToken = scope.Token
                        Failures = scope
                    }

                let leftTask = __runtimeAsyncReturn (left.Invoke operandContext)

                scope.Watch leftTask

                let rightResult =
                    try
                        right.Invoke operandContext
                    with error ->
                        scope.Fail error
                        Unchecked.defaultof<'B>

                if not leftTask.IsCompleted then
                    AsyncHelpers.UnsafeAwaitAwaiter(leftTask.GetAwaiter())

                struct (scope.GetResult(leftTask, context.Failures), rightResult)
            finally
                scope.Release())

[<Struct; NoEquality; NoComparison; CompiledName("FSharpAsync2`1")>]
type Async2<'T> (invocation: Async2Invocation<'T>) =

    /// Builder plumbing: starts a tail callee directly in the caller's frame, or hands it to a tail-call chain.
    [<EditorBrowsable(EditorBrowsableState.Never)>]
    member _.Invocation = invocation

    /// Starts this computation as a start of its own, with its own trampoline, for callers outside builder code that
    /// pass no parent.
    [<EditorBrowsable(EditorBrowsableState.Never)>]
    // Keep trampoline internals out of runtime-async inline expansions.
    [<MethodImpl(MethodImplOptions.NoInlining)>]
    member _.StartIsolated ct =
        Async2Start.startIsolated invocation ct

    /// Builder plumbing: runs this computation as the new `start`, for builder code that awaits it but cannot nest it in
    /// its own start: an operand of `and!`, which has another token, or a builder without starts.
    [<EditorBrowsable(EditorBrowsableState.Never)>]
    [<MethodImpl(MethodImplOptions.NoInlining)>]
    member _.StartAwaited(start) =
        Async2Start.startAwaited start invocation

    /// Builder plumbing: starts this computation nested in `start`.
    [<EditorBrowsable(EditorBrowsableState.Never)>]
    [<MethodImpl(MethodImplOptions.NoInlining)>]
    member _.StartNested(start) =
        Async2Start.start start invocation

/// Builder code: `'T` is the type of this piece.
type Async2Code<'R, 'T> = Async2Context<'R> -> 'T

open Async2BuilderSources

module Async2BuilderHelpers =
    let inline check (cancellationToken: CancellationToken) =
        cancellationToken.ThrowIfCancellationRequested()

    /// Runs `computation` as a start of its own, and waits for its result.
    let inline awaitAsStart (context: SourceContext) (computation: Async2<'T>) =
        let start = Async2Start.Create context.CancellationToken
        computation.StartAwaited start |> ExceptionCache.awaitStart start context.Failures

    let inline ofAsync2 (computation: Async2<'T>) =
        Source(fun context -> awaitAsStart context computation)

    /// The context of a source that a frame with context `ctx` runs.
    let inline sourceContext (ctx: Async2Context<'R>) : SourceContext =
        {
            CancellationToken = ctx.CancellationToken
            Failures = ctx.Start
        }

    /// Starts `computation` nested in the start of the frame with context `ctx`, and waits for its result.
    ///
    /// The start goes through `StartNested`, which returns a task, so the call and the await are not fused into an
    /// async call of the runtime. Fusing them was measured: a fused chain of frames that suspends or bounces
    /// allocates more than a task for each frame.
    let inline awaitNested (ctx: Async2Context<'R>) (computation: Async2<'T>) =
        computation.StartNested ctx.Start |> ExceptionCache.await ctx.Start

open Async2BuilderHelpers

// Each builder member is `NoDynamicInvocation`. A consumer has to inline them all, so that the compiler makes a
// runtime-async method. A consumer that does not use `LangVersion` `preview` otherwise compiles without an error, calls
// the compiled members outside a runtime-async method, and gets wrong values (dotnet/fsharp#21001).
type Async2Builder() =

    // The code type of the builder is `Async2Context -> 'T`: the context of the frame is passed along as state to
    // every delayed continuation.
    //
    // The members apply a generator, a loop body, a handler or a continuation in two steps, as `(generator ()) ctx`,
    // and not as `generator () ctx`. The optimizer reduces the application of a lambda to two arguments only when
    // the lambda takes both. The lambda of a generator takes only `()`, and its body often starts with a `let` or a
    // statement before the lambda of `ctx`. Then the closures stay, and each `let mutable` that they capture becomes a
    // ref cell. A loop then allocates on each iteration. With two applications, the optimizer reduces
    // `generator ()` first. Then it finds the lambda at the end of the result and reduces its application to `ctx`.
    [<NoDynamicInvocation>]
    member inline _.Delay([<InlineIfLambda>] generator: unit -> Async2Code<'R, 'T>) : Async2Code<'R, 'T> =
        fun ctx ->
            check ctx.CancellationToken
            (generator ()) ctx

    [<NoDynamicInvocation>]
    member inline _.Zero() : Async2Code<'R, unit> =
        fun ctx ->
            check ctx.CancellationToken
            ()

    [<NoDynamicInvocation>]
    member inline _.Return(value: 'T) : Async2Code<'R, 'T> =
        fun ctx ->
            check ctx.CancellationToken
            value

    [<NoDynamicInvocation>]
    member inline _.Combine([<InlineIfLambda>] first: Async2Code<'R, unit>, [<InlineIfLambda>] second: Async2Code<'R, 'T>)
        : Async2Code<'R, 'T> =
        // `first` is not always a lambda: an `if` or a `match` gives a different code in each branch. The optimizer
        // puts such a value into its application only when the application comes first, before the check. Then it
        // applies each branch directly, and no closure stays. It does this only for two branches or fewer, so a
        // `match` of three cases or more keeps its closures.
        fun ctx ->
            first ctx
            check ctx.CancellationToken
            second ctx

    [<NoDynamicInvocation>]
    member inline _.TryWith ([<InlineIfLambda>] body, [<InlineIfLambda>] handler) : Async2Code<'R, 'T> =
        fun ctx ->
            check ctx.CancellationToken
            try
                body ctx
            with error ->
                // The mark stays while the handler runs: a handler that rethrows the same object, such as a
                // `when` that does not match, propagates the failure, and the parent uses the cached trace.
                // If the parent captured the trace again at each such frame, the trace would grow by one
                // section per frame. A handler that returns has handled the failure.
                check ctx.CancellationToken
                let result = (handler error) ctx
                ExceptionCache.handled ctx.Start
                result

    [<NoDynamicInvocation>]
    member inline _.TryFinally ([<InlineIfLambda>] body, [<InlineIfLambda>] compensation) : Async2Code<'R, 'T> =
        fun ctx ->
            try
                check ctx.CancellationToken
                body ctx
            finally
                compensation ()

    [<NoDynamicInvocation>]
    member inline _.Using(resource: 'T :> IDisposable | null, [<InlineIfLambda>] body) : Async2Code<'R, 'U> =
        fun ctx ->
            try
                check ctx.CancellationToken
                (body resource) ctx
            finally
                if not (isNull (box resource)) then resource.Dispose()

    [<NoDynamicInvocation>]
    member inline _.While([<InlineIfLambda>] guard: unit -> bool, [<InlineIfLambda>] body) : Async2Code<'R, unit> =
        fun ctx ->
            while guard () do
                check ctx.CancellationToken
                body ctx
            check ctx.CancellationToken

    [<NoDynamicInvocation>]
    member inline _.For(sequence: seq<'T>, [<InlineIfLambda>] body) : Async2Code<'R, unit> =
        fun ctx ->
            for item in sequence do
                check ctx.CancellationToken
                (body item) ctx
            check ctx.CancellationToken

    [<NoDynamicInvocation>]
    member inline _.Bind([<InlineIfLambda>] source: Source<'T>, [<InlineIfLambda>] continuation) : Async2Code<'R, 'U> =
        fun ctx ->
            check ctx.CancellationToken
            (continuation (source.Invoke(sourceContext ctx))) ctx

    [<NoDynamicInvocation>]
    member inline _.ReturnFrom([<InlineIfLambda>] source: Source<'T>) : Async2Code<'R, 'T> =
        fun ctx -> source.Invoke(sourceContext ctx)

    [<NoDynamicInvocation>]
    member inline _.ReturnFromFinal([<InlineIfLambda>] source: Source<'T>) : Async2Code<'R, 'T> =
        fun ctx -> source.Invoke(sourceContext ctx)

    [<NoDynamicInvocation>]
    member inline _.MergeSources([<InlineIfLambda>] left: Source<'A>, [<InlineIfLambda>] right: Source<'B>) =
        merge left right

    [<NoDynamicInvocation>]
    member inline _.Run([<InlineIfLambda>] code: Async2Code<'R, 'R>) : Async2<'R> =
        Async2(fun ctx -> __runtimeAsyncReturn(code ctx))

    [<NoDynamicInvocation>]
    member inline _.Source(computation: Async2<'T>) = computation

    [<NoDynamicInvocation>]
    member inline _.ReturnFrom(computation: Async2<'R>) : Async2Code<'R, 'R> =
        fun ctx -> awaitNested ctx computation

    [<NoDynamicInvocation>]
    member inline _.ReturnFromFinal(computation: Async2<'R>) : Async2Code<'R, 'R> =
        fun ctx ->
            match ctx.Chain with
            | Some chain ->
                // This frame runs in a tail-call chain: hand the callee over and let the frame finish.
                TailChain.handOver chain computation.Invocation
                Unchecked.defaultof<_>
            | None ->
                // Start a chain that runs the callee, then each computation it hands over in turn.
                TailChain.run ctx.Start computation.Invocation |> ExceptionCache.await ctx.Start

    [<NoDynamicInvocation>]
    member inline _.Bind(computation: Async2<'T>, [<InlineIfLambda>] continuation) : Async2Code<'R, 'U> =
        fun ctx ->
            check ctx.CancellationToken
            (continuation (awaitNested ctx computation)) ctx

    [<NoDynamicInvocation>]
    member inline _.MergeSources(left: Async2<'A>, [<InlineIfLambda>] right: Source<'B>) =
        merge (ofAsync2 left) right

    [<NoDynamicInvocation>]
    member inline _.MergeSources([<InlineIfLambda>] left: Source<'A>, right: Async2<'B>) =
        merge left (ofAsync2 right)

    [<NoDynamicInvocation>]
    member inline _.MergeSources(left: Async2<'A>, right: Async2<'B>) =
        merge (ofAsync2 left) (ofAsync2 right)

[<AutoOpen>]
module Async2BuilderAsyncDisposableExtensions =
    type Async2Builder with
        [<NoDynamicInvocation>]
        member inline _.Using(resource: 'T :> IAsyncDisposable | null, [<InlineIfLambda>] body) : Async2Code<'R, 'U> =
            fun ctx ->
                try
                    check ctx.CancellationToken
                    (body resource) ctx
                finally
                    if not (isNull (box resource)) then
                        resource.DisposeAsync() |> AsyncHelpers.Await

        [<NoDynamicInvocation>]
        member inline this.For(sequence: IAsyncEnumerable<'T>, [<InlineIfLambda>] body) : Async2Code<'R, unit> =
            fun ctx ->
                this.Using
                    (sequence.GetAsyncEnumerator ctx.CancellationToken,
                     fun enumerator ctx ->
                         while enumerator.MoveNextAsync()
                               |> AsyncHelpers.Await do
                             check ctx.CancellationToken
                             (body enumerator.Current) ctx
                         check ctx.CancellationToken)
                    ctx

[<AutoOpen>]
module Async2BuilderAwaitableExtensions =
    type Async2Builder with
        [<NoDynamicInvocation>]
        member inline _.Source(awaitable) = ofAwaitable awaitable

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] coldAwaitable) =
            ofAwaitable (coldAwaitable ())

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] cancellableAwaitable) =
            ofCancellableAwaitable cancellableAwaitable

[<AutoOpen>]
module Async2BuilderSourceExtensions =
    type Async2Builder with

        // Accepted sources for For
        [<NoDynamicInvocation>]
        member inline _.Source(sequence: 'T seq) = sequence
        [<NoDynamicInvocation>]
        member inline _.Source(sequence: IAsyncEnumerable<'T>) = sequence

        // Canonical runtime async Bind sources
        [<NoDynamicInvocation>]
        member inline _.Source(task: Task<'T>) = Source(fun _ -> task |> AsyncHelpers.Await)
        [<NoDynamicInvocation>]
        member inline _.Source(task: Task) = Source(fun _ -> task |> AsyncHelpers.Await)
        [<NoDynamicInvocation>]
        member inline _.Source(task: ValueTask<'T>) = Source(fun _ -> task |> AsyncHelpers.Await)
        [<NoDynamicInvocation>]
        member inline _.Source(task: ValueTask) = Source(fun _ -> task |> AsyncHelpers.Await)

        [<NoDynamicInvocation>]
        member inline _.Source(_: CurrentCancellationToken) = Source(fun context -> context.CancellationToken)

        // Cold start sources
        [<NoDynamicInvocation>]
        member inline _.Source(computation: Async<'T>) =
            Source(fun context -> Async.StartImmediateAsTask(computation, context.CancellationToken) |> AsyncHelpers.Await)

[<AutoOpen>]
module Async2BuilderColdTaskExtensions =
    type Async2Builder with

        // The general overloads accept these sources too. But the runtime creates no task for an async method only if
        // the await is directly on the call, and an awaiter hides the call.
        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] createTask: CancellationToken -> Task<'T>) =
            Source(fun context -> AsyncHelpers.Await(createTask context.CancellationToken))

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] createTask: CancellationToken -> Task) =
            Source(fun context -> AsyncHelpers.Await(createTask context.CancellationToken))

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] createTask: CancellationToken -> ValueTask<'T>) =
            Source(fun context -> AsyncHelpers.Await(createTask context.CancellationToken))

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] createTask: CancellationToken -> ValueTask) =
            Source(fun context -> AsyncHelpers.Await(createTask context.CancellationToken))

[<AutoOpen>]
module Async2BuilderImpl =
    let async2 = Async2Builder()
