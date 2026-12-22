namespace Microsoft.FSharp.Control

#nowarn "57"
#nowarn "1204"

open System
open System.Collections.Generic
open System.Runtime.CompilerServices
open System.Runtime.ExceptionServices
open System.Threading
open System.Threading.Tasks
open Microsoft.FSharp.Core.CompilerServices

/// A non-tail `yield!` of an asynchronous source, and an entry on the driver's stack while the
/// source runs. When the source ends, its fault is stored here so the yielding parent rethrows it
/// at the `yield!` site, where the parent's handlers can observe it.
[<Sealed; AllowNullLiteral; ComponentModel.EditorBrowsable(ComponentModel.EditorBrowsableState.Never)>]
type AsyncSeq2Frame<'T>(source: IAsyncEnumerable<'T>) =
    /// The open enumerator running this frame's source, while the frame is on the stack.
    [<DefaultValue>]
    val mutable internal Enumerator: IAsyncEnumerator<AsyncSeq2Step<'T>>

    [<DefaultValue>]
    val mutable internal Next: AsyncSeq2Frame<'T>

    [<DefaultValue>]
    val mutable internal Error: exn

    member _.Source = source

    member this.ThrowIfFailed() =
        if not (isNull this.Error) then
            ExceptionDispatchInfo.Throw this.Error

/// One step of a raw AsyncSeq2 source; consumed by AsyncSeq2Enumerator.
and [<Struct; NoEquality; NoComparison; ComponentModel.EditorBrowsable(ComponentModel.EditorBrowsableState.Never)>] AsyncSeq2Step<'T> =
    | Value of value: 'T
    | Source of frame: AsyncSeq2Frame<'T>
    | TailSource of source: IAsyncEnumerable<'T>

/// Presents a foreign async enumerator as a step producer, so the driver handles one enumerator shape.
[<Sealed>]
type internal AsyncSeq2External<'T>(inner: IAsyncEnumerator<'T>) =
    interface IAsyncEnumerator<AsyncSeq2Step<'T>> with
        member _.Current = Value inner.Current
        member _.MoveNextAsync() = inner.MoveNextAsync()
        member _.DisposeAsync() = inner.DisposeAsync()


/// Lifecycle of an AsyncSeq2 enumeration: Idle <-> Moving, then Done.
type internal AsyncSeq2State =
    | Idle = 0
    | Moving = 1
    /// Completed, faulted or disposed; every enumerator has been closed.
    | Done = 2

/// The step of a source that an enumerator started outside its async method, if any, and the decision to do so.
///
/// That is the fast path for a step that completes at once. But if the step suspends there, the runtime must create a
/// task for it, which it does not need for a step that an async method awaits directly. So each step that suspends stops
/// the attempts for a while, and twice as long as the one before.
[<Struct; NoEquality; NoComparison>]
type internal EarlyStep =
    [<DefaultValue(false)>]
    val mutable step: ValueTask<bool>

    [<DefaultValue(false)>]
    val mutable isStarted: bool

    [<DefaultValue(false)>]
    val mutable pause: int

    [<DefaultValue(false)>]
    val mutable remaining: int

    /// True if the enumerator must leave the next step to its async method.
    member inline this.Skip() =
        this.remaining <> 0 && this.CountDown()

    member this.CountDown() =
        this.remaining <- this.remaining - 1
        true

    /// The step completed at once.
    member inline this.Completed() =
        if this.pause <> 0 then
            this.pause <- 0

    /// Keeps `step` for the async method.
    member this.Keep(step: ValueTask<bool>) =
        this.step <- step
        this.isStarted <- true

        if not step.IsCompleted then
            this.pause <- min 127 (2 * this.pause + 1)
            this.remaining <- this.pause

    member this.IsStarted = this.isStarted

    /// Takes the kept step.
    member this.Take() =
        let step = this.step
        this.isStarted <- false
        this.step <- Unchecked.defaultof<_>
        step

/// The flow state of a thread: what an async method restores for its caller when it returns. Code that runs outside the
/// async method of an enumerator restores it with this.
[<Struct; NoEquality; NoComparison>]
type internal FlowState =
    {
        Context: ExecutionContext | null
        SynchronizationContext: SynchronizationContext | null
    }

    static member Capture() =
        {
            Context = ExecutionContext.Capture()
            SynchronizationContext = SynchronizationContext.Current
        }

    member this.Restore() =
        if not (obj.ReferenceEquals(SynchronizationContext.Current, this.SynchronizationContext)) then
            SynchronizationContext.SetSynchronizationContext this.SynchronizationContext

        // Null while the flow is suppressed.
        match this.Context with
        | null -> ()
        | context when obj.ReferenceEquals(context, ExecutionContext.Capture()) -> ()
        | context -> ExecutionContext.Restore context

type internal Progress =
    | Running = 0
    | Produced = 1
    | Completed = 2

[<Struct; NoEquality; NoComparison>]
type internal Outcome<'T> =
    | Yielded
    | Continue
    | Ended of error: exn * tail: IAsyncEnumerable<'T> voption

[<Struct; NoEquality; NoComparison>]
type internal Closed =
    /// The frame now runs its tail source.
    | HandedOff
    /// The frame is gone; its outcome is stored on it for the parent below.
    | Reported
    /// The root frame is gone; the enumeration ends with this fault (or none).
    | Finished of error: exn

/// An asynchronous sequence, compatible with IAsyncEnumerable<'T>.
/// Nested `AsyncSeq2` sources are driven iteratively by the outermost enumerator, so deep or
/// recursive `yield!` does not grow the call stack.
[<Sealed>]
type AsyncSeq2Core<'T> private (source: IAsyncEnumerable<AsyncSeq2Step<'T>>) =

    [<ComponentModel.EditorBrowsable(ComponentModel.EditorBrowsableState.Never)>]
    static member Create(source: IAsyncEnumerable<AsyncSeq2Step<'T>>) = AsyncSeq2Core source

    member internal _.RawEnumerator(cancellationToken) =
        source.GetAsyncEnumerator(cancellationToken)

    member this.GetAsyncEnumerator(?cancellationToken: CancellationToken) =
        (this :> IAsyncEnumerable<'T>).GetAsyncEnumerator(defaultArg cancellationToken CancellationToken.None)

    interface IAsyncEnumerable<'T> with
        member _.GetAsyncEnumerator(cancellationToken) =
            new AsyncSeq2Enumerator<'T>(source.GetAsyncEnumerator cancellationToken, cancellationToken)
            :> IAsyncEnumerator<'T>

/// One enumeration of an AsyncSeq2: drives the root and every nested source it yields.
/// Live enumerators form a stack of frames, innermost on top; the root is the bottom frame.
/// A frame is pushed only once its enumerator is open and popped before that enumerator is
/// disposed, so a failing open or dispose never leaves a dead enumerator on the stack.
and [<Sealed>] internal AsyncSeq2Enumerator<'T>(root: IAsyncEnumerator<AsyncSeq2Step<'T>>, token: CancellationToken) =
    let mutable state = AsyncSeq2State.Idle
    let mutable top = AsyncSeq2Frame<'T>(null)
    let mutable current = Unchecked.defaultof<'T>
    let mutable early = EarlyStep()
    do top.Enumerator <- root

    member private _.Open(source: IAsyncEnumerable<'T>) : IAsyncEnumerator<AsyncSeq2Step<'T>> =
        match source with
        | :? AsyncSeq2Core<'T> as nested -> nested.RawEnumerator token
        | _ -> AsyncSeq2External(source.GetAsyncEnumerator token)

    /// Runs a non-tail `yield!` child above its parent. If the child cannot be opened, the parent
    /// stays on top and rethrows the fault at the `yield!` site.
    member private this.Push(frame: AsyncSeq2Frame<'T>) =
        try
            frame.Enumerator <- this.Open frame.Source
            frame.Next <- top
            top <- frame
        with e ->
            frame.Error <- e

    /// Pops `frame` and disposes its enumerator, returning the dispose fault if any, else `error`.
    member private _.DisposeFrame(frame: AsyncSeq2Frame<'T>, error: exn) : ValueTask<exn> =
        __runtimeAsyncReturnValueTask (
            let mutable error = error

            try
                AsyncHelpers.Await(frame.Enumerator.DisposeAsync())
            with e ->
                error <- e

            frame.Enumerator <- null
            error
        )

    /// Closes the ended top `frame`. A tail `yield!` hands the frame to its child once the parent is
    /// closed. Otherwise the outcome goes to the frame below (ValueNone), or, when the root has
    /// ended, is returned as its final result (ValueSome).
    member private this.Close(frame: AsyncSeq2Frame<'T>, error: exn, tail: IAsyncEnumerable<'T> voption) : ValueTask<Closed> =
        __runtimeAsyncReturnValueTask (
            top <- frame.Next
            let mutable error = AsyncHelpers.Await(this.DisposeFrame(frame, error))

            let handedOff =
                match tail with
                | ValueSome next when isNull error ->
                    try
                        frame.Enumerator <- this.Open next
                        top <- frame
                        true
                    with e ->
                        error <- e
                        false
                | _ -> false

            if handedOff then
                HandedOff
            else
                frame.Next <- null

                if isNull top then
                    Finished error
                else
                    frame.Error <- error
                    Reported
        )

    /// Drives the frames until one produces a value or the root ends.
    member private this.MoveNextCore() : ValueTask<bool> =
        __runtimeAsyncReturnValueTask (
            let mutable progress = Progress.Running

            try
                while progress = Progress.Running do
                    let frame = top

                    // What the top frame's enumerator did: a step, or its end (with fault and/or tail hand-off).
                    let outcome =
                        try
                            // Two awaits, because the runtime needs no task only for an await directly on the call.
                            let hasNext =
                                if early.IsStarted then
                                    AsyncHelpers.Await(early.Take())
                                else
                                    AsyncHelpers.Await(frame.Enumerator.MoveNextAsync())

                            if hasNext then
                                match frame.Enumerator.Current with
                                | Value value ->
                                    current <- value
                                    Yielded
                                | Source child ->
                                    this.Push child
                                    Continue
                                | TailSource next -> Ended(null, ValueSome next)
                            else
                                Ended(null, ValueNone)
                        with e ->
                            Ended(e, ValueNone)

                    match outcome with
                    | Yielded -> progress <- Progress.Produced
                    | Continue -> ()
                    | Ended(error, tail) ->
                        match AsyncHelpers.Await(this.Close(frame, error, tail)) with
                        | HandedOff
                        | Reported -> ()
                        | Finished error ->
                            progress <- Progress.Completed
                            current <- Unchecked.defaultof<'T>

                            if not (isNull error) then
                                ExceptionDispatchInfo.Throw error

                progress = Progress.Produced
            finally
                // Published to the next caller by completion of the returned task.
                state <- if progress = Progress.Completed then AsyncSeq2State.Done else AsyncSeq2State.Idle
        )

    /// Runs one step of the top frame. True if it produced a value at once. Otherwise, the step is kept for the driver.
    member private _.TryMoveNext() : bool =
        let flow = FlowState.Capture()
        let mutable produced = false

        try
            let step = top.Enumerator.MoveNextAsync()

            if not step.IsCompletedSuccessfully then
                early.Keep step
            else
                early.Completed()

                // The result can be read only once from some sources.
                let hasNext = step.Result

                if hasNext then
                    match top.Enumerator.Current with
                    | Value value ->
                        current <- value
                        produced <- true
                    | _ -> ()

                if not produced then
                    early.Keep(ValueTask<bool> hasNext)
        with e ->
            early.Keep(ValueTask.FromException<bool> e)

        flow.Restore()
        produced

    member private this.DisposeCore() : ValueTask =
        __runtimeAsyncReturnValueTaskUnit (
            let mutable error: exn = null

            while not (isNull top) do
                let frame = top
                top <- frame.Next
                frame.Next <- null
                error <- AsyncHelpers.Await(this.DisposeFrame(frame, error))

            if not (isNull error) then
                ExceptionDispatchInfo.Throw error
        )

    interface IAsyncEnumerator<'T> with
        member _.Current = current

        /// An enumerator has one consumer, which calls these members one after another. So the state needs no atomic
        /// operations: it detects a call that overlaps a pending one, not calls from two threads at the same instant.
        member this.MoveNextAsync() =
            match state with
            | AsyncSeq2State.Idle ->
                state <- AsyncSeq2State.Moving

                if not (early.Skip()) && this.TryMoveNext() then
                    state <- AsyncSeq2State.Idle
                    ValueTask<bool> true
                else
                    // Return this call directly. If this method looks at the result, the runtime must create a task.
                    this.MoveNextCore()
            | AsyncSeq2State.Done -> ValueTask<bool>(false)
            | _ -> invalidOp "Concurrent MoveNextAsync calls are not supported."

        member this.DisposeAsync() =
            match state with
            | AsyncSeq2State.Idle ->
                state <- AsyncSeq2State.Done
                this.DisposeCore()
            | AsyncSeq2State.Moving -> invalidOp "DisposeAsync cannot be called while MoveNextAsync is pending."
            | _ -> ValueTask()

/// Builds a cold asynchronous sequence whose bindings share the enumerator's cancellation token.
// Each builder member is `NoDynamicInvocation`, for the reason given at `Async2Builder`.
type AsyncSeq2Builder() =

    [<NoDynamicInvocation>]
    member inline _.Zero() : seq<AsyncSeq2Step<'T>> = Seq.empty

    [<NoDynamicInvocation>]
    member inline _.Yield(value) = Seq.singleton (Value value)

    [<NoDynamicInvocation>]
    member inline _.Delay([<InlineIfLambda>] body: unit -> seq<AsyncSeq2Step<'T>>) = body

    [<NoDynamicInvocation>]
    member inline _.Combine(first, [<InlineIfLambda>] rest) = Seq.append first (Seq.delay rest)

    [<NoDynamicInvocation>]
    member inline _.For(source: seq<'U>, [<InlineIfLambda>] body: 'U -> seq<AsyncSeq2Step<'T>>) =
        Seq.collect body source

    [<NoDynamicInvocation>]
    member inline _.While([<InlineIfLambda>] guard, [<InlineIfLambda>] body) =
        RuntimeHelpers.EnumerateWhile guard (Seq.delay body)

    [<NoDynamicInvocation>]
    member inline _.TryFinally([<InlineIfLambda>] body, [<InlineIfLambda>] compensation) =
        RuntimeHelpers.EnumerateThenFinally (Seq.delay body) compensation

    [<NoDynamicInvocation>]
    member inline _.TryWith([<InlineIfLambda>] body, [<InlineIfLambda>] handler) =
        RuntimeHelpers.EnumerateTryWith (Seq.delay body) (fun _ -> 1) handler

    [<NoDynamicInvocation>]
    member inline _.Using(resource: 'R, [<InlineIfLambda>] body: 'R -> seq<'T>) =
        RuntimeHelpers.EnumerateThenFinally (Seq.delay (fun () -> body resource)) (fun () ->
            match box resource with
            | :? IAsyncDisposable as disposable -> AsyncHelpers.Await(disposable.DisposeAsync())
            | :? IDisposable as disposable -> disposable.Dispose()
            | _ -> ())

    [<NoDynamicInvocation>]
    member inline _.For(source: IAsyncEnumerable<'U>, [<InlineIfLambda>] body: 'U -> seq<'T>) =
        Seq.delay (fun () ->
            let enumerator =
                source.GetAsyncEnumerator(StateMachineHelpers.__runtimeAsyncSequenceCancellationToken ())

            RuntimeHelpers.EnumerateThenFinally
                (RuntimeHelpers.EnumerateWhile
                    (fun () -> AsyncHelpers.Await(enumerator.MoveNextAsync()))
                    (Seq.delay (fun () -> body enumerator.Current)))
                (fun () -> AsyncHelpers.Await(enumerator.DisposeAsync())))

    [<NoDynamicInvocation>]
    member inline this.YieldFrom(source: seq<'T>) =
        this.For(source, fun value -> this.Yield value)

    [<NoDynamicInvocation>]
    member inline this.YieldFromFinal(source: seq<'T>) = this.YieldFrom source

    [<NoDynamicInvocation>]
    member inline _.YieldFrom(source: IAsyncEnumerable<'T>) =
        Seq.delay (fun () ->
            let frame = AsyncSeq2Frame<'T>(source)

            Seq.append
                (Seq.singleton (Source frame))
                (Seq.delay (fun () ->
                    frame.ThrowIfFailed()
                    Seq.empty)))

    [<NoDynamicInvocation>]
    member inline _.YieldFromFinal(source: IAsyncEnumerable<'T>) = Seq.singleton (TailSource source)

    [<NoDynamicInvocation>]
    member inline _.Bind
        (
            [<InlineIfLambda>] source: Async2BuilderSources.Source<'U>,
            [<InlineIfLambda>] continuation: 'U -> seq<AsyncSeq2Step<'T>>
        ) =
        let ct = __runtimeAsyncSequenceCancellationToken ()
        continuation (source.Invoke(Async2BuilderSources.SourceContext.OfToken ct))

    [<NoDynamicInvocation>]
    member inline _.Run([<InlineIfLambda>] recipe: unit -> seq<AsyncSeq2Step<'T>>) : IAsyncEnumerable<'T> =
        __runtimeAsyncSequence recipe |> AsyncSeq2Core<'T>.Create :> _

[<AutoOpen>]
module AsyncSeq2BuilderSourceExtensionsLowPriority =
    type AsyncSeq2Builder with

        [<NoDynamicInvocation>]
        member inline _.Source(awaitable) =
            Async2BuilderSources.ofAwaitable awaitable

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] coldAwaitable) =
            Async2BuilderSources.ofAwaitable (coldAwaitable ())

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] cancellableAwaitable) =
            Async2BuilderSources.ofCancellableAwaitable cancellableAwaitable

[<AutoOpen>]
module AsyncSeq2BuilderSourceExtensionsMediumPriority =
    type AsyncSeq2Builder with
        [<NoDynamicInvocation>]
        member inline _.Source(task: #Task<_>) =
            Async2BuilderSources.ofAwaitable task

        [<NoDynamicInvocation>]
        member inline _.Source(computation: Async2<'T>) = Async2BuilderHelpers.ofAsync2 computation

        [<NoDynamicInvocation>]
        member inline _.Source(computation: Async<'T>) =
            Async2BuilderSources.Source(fun context -> Async.StartImmediateAsTask(computation, context.CancellationToken) |> AsyncHelpers.Await)

        [<NoDynamicInvocation>]
        member inline _.Source(_: CurrentCancellationToken) = Async2BuilderSources.Source(fun context -> context.CancellationToken)

        [<NoDynamicInvocation>]
        member inline _.Source(source: seq<'T>) = source
        [<NoDynamicInvocation>]
        member inline _.Source(source: IAsyncEnumerable<'T>) = source

[<AutoOpen>]
module AsyncSeq2BuilderSourceExtensionsHighPriority =
    type AsyncSeq2Builder with

        [<NoDynamicInvocation>]
        member inline _.Source(task: Task<'T>) =
            Async2BuilderSources.Source(fun _ -> AsyncHelpers.Await task)

        [<NoDynamicInvocation>]
        member inline _.Source(task: Task) =
            Async2BuilderSources.Source(fun _ -> AsyncHelpers.Await task)

        [<NoDynamicInvocation>]
        member inline _.Source(task: ValueTask<'T>) =
            Async2BuilderSources.Source(fun _ -> AsyncHelpers.Await task)

        [<NoDynamicInvocation>]
        member inline _.Source(task: ValueTask) =
            Async2BuilderSources.Source(fun _ -> AsyncHelpers.Await task)

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] createTask: CancellationToken -> Task<'T>) =
            Async2BuilderSources.Source(fun context -> AsyncHelpers.Await(createTask context.CancellationToken))

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] createTask: CancellationToken -> Task) =
            Async2BuilderSources.Source(fun context -> AsyncHelpers.Await(createTask context.CancellationToken))

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] createTask: CancellationToken -> ValueTask<'T>) =
            Async2BuilderSources.Source(fun context -> AsyncHelpers.Await(createTask context.CancellationToken))

        [<NoDynamicInvocation>]
        member inline _.Source([<InlineIfLambda>] createTask: CancellationToken -> ValueTask) =
            Async2BuilderSources.Source(fun context -> AsyncHelpers.Await(createTask context.CancellationToken))

[<AutoOpen>]
module AsyncSeq2BuilderInstance =
    /// Builds an asynchronous sequence that can be consumed by async2 or .NET async enumeration.
    let asyncSeq2 = AsyncSeq2Builder()
