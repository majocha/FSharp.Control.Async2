// Copyright (c) Microsoft Corporation. All Rights Reserved.
// Runtime-async adaptation for Async2.

namespace Microsoft.FSharp.Control

open System
open System.IO
open System.Net
open System.Reflection
open System.Runtime.CompilerServices
open System.Threading
open System.Threading.Tasks

open Microsoft.FSharp.Core
open Microsoft.FSharp.Core.CompilerServices
open Microsoft.FSharp.Control.Async2BuilderHelpers
open Microsoft.FSharp.Control.Async2BuilderSources

module internal Async2RuntimeHelpers =
    let mutable defaultCancellationTokenSource = new CancellationTokenSource()

    let getDefaultCancellationToken () =
        defaultCancellationTokenSource.Token

    let replaceDefaultCancellationToken () =
        let oldSource = defaultCancellationTokenSource
        defaultCancellationTokenSource <- new CancellationTokenSource()
        oldSource.Cancel()
        oldSource.Dispose()

    let getToken token =
        defaultArg token (getDefaultCancellationToken ())

    /// Starts `computation` on this thread, with a trampoline of its own.
    let startIsolated cancellationToken (computation: Async2<'T>) =
        Async2Start.startIsolated computation.Invocation cancellationToken

    let startOnThreadPool cancellationToken (computation: Async2<'T>) =
        Task.Run<'T>(fun () -> startIsolated cancellationToken computation)

    /// Runs `continuation` when `task` completes, on the thread that completes it, whatever the outcome.
    let onCompleted (continuation: Task<'T> -> unit) (task: Task<'T>) =
        task.ContinueWith(
            Action<Task<'T>>(continuation),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        )
        |> ignore

    let cancellationTokenAsync = Async2(fun ctx -> Task.FromResult(ctx.CancellationToken))

    /// Starts a worker of `scope` on the thread pool, as a start of its own. A failure of the worker settles the scope,
    /// unless the scope is already cancelled. The task of the worker never fails.
    let inline startWorker (scope: ConcurrentScope) ([<InlineIfLambda>] body: Async2Context<unit> -> unit) =
        Async2<unit>(fun ctx ->
            __runtimeAsyncReturn (
                try
                    check ctx.CancellationToken
                    body ctx
                with error ->
                    if not scope.IsCancellationRequested then
                        // With the trace that the start of the worker cached.
                        ExceptionCache.failureOf ctx.Start.Failure error |> scope.Settle
            ))
        |> startOnThreadPool scope.Token

    /// Starts the workers of a new scope and waits for all of them. Returns the outcome that settled the scope, or
    /// null, and rethrows a failure. There is no cancellation check between the start and the wait, so once a worker
    /// has started, the caller waits for all of them.
    let runWorkers (startWorkers: ConcurrentScope -> Task<unit> array) : Async2<objnull> =
        Async2(fun ctx ->
            __runtimeAsyncReturn (
                let scope = ConcurrentScope.Create ctx.CancellationToken

                try
                    let finished = Task.WhenAll(startWorkers scope)

                    if not finished.IsCompleted then
                        AsyncHelpers.UnsafeAwaitAwaiter(finished.GetAwaiter())

                    scope.GetOutcome ctx.Start
                finally
                    scope.Release()
            ))

    /// Starts `computation` with `start`. When creation options are given, the returned task is created with
    /// them and completes once the computation has finished.
    let startAsTask start cancellationToken (computation: Async2<'T>) taskCreationOptions : Task<'T> =
        match taskCreationOptions with
        | None
        | Some TaskCreationOptions.None -> start cancellationToken computation
        | Some (options: TaskCreationOptions) ->
            let completion = TaskCompletionSource<'T>(options)
            let running: Task<'T> = start cancellationToken computation
            running |> onCompleted (fun running -> completion.TrySetFromTask running |> ignore)
            completion.Task

    /// The result of a callback-driven operation, settled exactly once by whichever comes first: the operation or
    /// cancellation. Dispose it when the wait is over, to stop listening to cancellation.
    [<Sealed>]
    type OnceCompletion<'T>() =
        let completion = TaskCompletionSource<'T>(TaskCreationOptions.RunContinuationsAsynchronously)
        let mutable claimed = 0
        let mutable registration = Unchecked.defaultof<CancellationTokenRegistration>

        member _.Task = completion.Task

        member _.IsClaimed = Volatile.Read(&claimed) = 1

        /// True only for the first caller, which then completes the task.
        member _.TryClaim() = Interlocked.Exchange(&claimed, 1) = 0

        member this.SetResult(value: 'T) =
            if this.TryClaim() then
                completion.SetResult value

        member this.SetException(error: exn) =
            if this.TryClaim() then
                completion.SetException error

        member this.SetCanceled(cancellationToken: CancellationToken) =
            if this.TryClaim() then
                completion.SetCanceled cancellationToken

        /// Completes a claimed operation with the outcome of `getResult`.
        member _.Complete(getResult: unit -> 'T) =
            try
                completion.TrySetResult(getResult ()) |> ignore
            with error ->
                completion.TrySetException error |> ignore

        /// On cancellation before the operation claims the result, runs `onCancel` and completes as canceled.
        member this.RegisterCancellation(cancellationToken: CancellationToken, onCancel: unit -> unit) =
            registration <-
                cancellationToken.Register(fun () ->
                    if this.TryClaim() then
                        onCancel ()
                        completion.SetCanceled cancellationToken)

        interface IDisposable with
            member _.Dispose() = registration.Dispose()

    /// The IAsyncResult of an operation that `Async2.AsBeginEnd` begins. The operation starts on the thread pool,
    /// so it never completes synchronously.
    [<Sealed>]
    type BeginEndResult<'T>(task: Task<'T>, cancellation: CancellationTokenSource, state: objnull) =
        member _.Task = task

        /// The source is not disposed, so a cancel after the operation completes has no effect.
        member _.Cancel() = cancellation.Cancel()

        interface IAsyncResult with
            member _.AsyncState = state
            member _.AsyncWaitHandle = (task :> IAsyncResult).AsyncWaitHandle
            member _.CompletedSynchronously = false
            member _.IsCompleted = task.IsCompleted

    /// Exceptions from a cooperative cancellation routine are ignored, as in FSharp.Core.
    let runCancelAction cancelAction =
        match cancelAction with
        | Some cancel ->
            try
                cancel ()
            with _ ->
                ()
        | None -> ()

    /// Creates a delegate of an arbitrary `'Delegate: delegate<'T, unit>` type that calls `f`.
    [<Sealed>]
    type FuncDelegate<'T>(f: 'T -> unit) =
        member _.Invoke(sender: obj, args: 'T) : unit =
            ignore sender
            f args

        static member Create<'Delegate when 'Delegate :> Delegate>(f) =
            let invoke =
                typeof<FuncDelegate<'T>>.GetMethod("Invoke", BindingFlags.Public ||| BindingFlags.NonPublic ||| BindingFlags.Instance)

            Delegate.CreateDelegate(typeof<'Delegate>, FuncDelegate<'T>(f), invoke) :?> 'Delegate

    /// Awaits a child started by `StartChild`. Like FSharp.Core, the timeout runs from the start of the await,
    /// and on expiry the child is canceled and allowed to finish before `TimeoutException` is raised.
    let awaitChildWithTimeout (childCancellation: CancellationTokenSource) (running: Task<'T>) millisecondsTimeout =
        match millisecondsTimeout with
        | 0 ->
            async2 {
                if running.IsCompleted then
                    return! running
                else
                    return raise (TimeoutException())
            }
        | timeout ->
            async2 {
                if not running.IsCompleted then
                    let! ct = CurrentCancellationToken
                    do!
                        (running :> Task)
                            .WaitAsync(TimeSpan.FromMilliseconds(float timeout), ct)
                            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing)

                    if not running.IsCompleted then
                        ct.ThrowIfCancellationRequested()
                        childCancellation.Cancel()
                        do! (running :> Task).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing)
                        raise (TimeoutException())

                return! running
            }

open Async2RuntimeHelpers

[<Sealed; CompiledName("FSharpAsync2")>]
type Async2 =

    static member DefaultCancellationToken =
        getDefaultCancellationToken ()

    static member CancelDefaultToken() =
        replaceDefaultCancellationToken ()

    static member CancellationToken = cancellationTokenAsync

    static member RunSynchronously(computation: Async2<'T>, ?timeout: int, ?cancellationToken: CancellationToken) =
        let timeout =
            match cancellationToken with
            | Some token when token.CanBeCanceled -> Timeout.Infinite
            | _ -> defaultArg timeout Timeout.Infinite
        let cancellationToken = getToken cancellationToken

        let start ct =
            if
                timeout = Timeout.Infinite
                && Thread.CurrentThread.IsThreadPoolThread
                && AwaitableHelpers.hasNoContext ()
            then
                computation |> startIsolated ct
            else
                computation |> startOnThreadPool ct

        match timeout with
        | Timeout.Infinite ->
            cancellationToken |> start |> _.GetAwaiter().GetResult()
        | timeout ->
            use cts = CancellationTokenSource.CreateLinkedTokenSource cancellationToken
            let task = start cts.Token
            let completed =
                try
                    task.Wait timeout
                with :? AggregateException ->
                    true

            if completed then
                task.GetAwaiter().GetResult()
            else
                cts.Cancel()
                // A timed-out computation must finish unwinding before its linked token is disposed.
                try
                    task.Wait()
                with :? AggregateException -> ()
                raise (TimeoutException())


    static member RunSynchronouslyImmediate
        (computation: Async2<'T>, ?cancellationToken: CancellationToken)
        =
        let pending = computation |> startIsolated (getToken cancellationToken)
        pending.GetAwaiter().GetResult()

    static member Start(computation: Async2<unit>, ?cancellationToken: CancellationToken) =
        let ct = getToken cancellationToken
        computation |> startOnThreadPool ct
        |> ignore

    static member StartAsTask
        (
            computation: Async2<'T>,
            ?taskCreationOptions: TaskCreationOptions,
            ?cancellationToken: CancellationToken
        )
        =
        let ct = getToken cancellationToken
        startAsTask startOnThreadPool ct computation taskCreationOptions

    static member StartChildAsTask(computation: Async2<'T>, ?taskCreationOptions: TaskCreationOptions) : Async2<Task<'T>> =
        async2 {
            let! ct = CurrentCancellationToken
            return startAsTask startIsolated ct computation taskCreationOptions
        }

    static member Catch(computation: Async2<'T>) : Async2<Choice<'T, exn>> =
        async2 {
            try
                let! result = computation
                return Choice1Of2 result
            with error ->
                return Choice2Of2 error
        }

    static member TryCancelled
        (computation: Async2<'T>, compensation: OperationCanceledException -> unit)
        : Async2<'T> =
        async2 {
            let! ct = CurrentCancellationToken
            try
                return! computation
            with
            | :? OperationCanceledException as ex when ex.CancellationToken = ct ->
                compensation ex
                return Unchecked.defaultof<'T>
        }

    static member OnCancel(interruption: unit -> unit) : Async2<IDisposable> =
        async2 {
            let! ct = CurrentCancellationToken

            // As in FSharp.Core, an exception from `interruption` is ignored.
            let registration =
                ct.Register(fun () ->
                    try
                        interruption ()
                    with _ ->
                        ())

            return
                { new IDisposable with
                    member _.Dispose() =
                        // The cancellation can end the computation, which disposes this, before it gets to
                        // `interruption`. So after a cancellation the registration must stay.
                        if not ct.IsCancellationRequested then
                            registration.Dispose() }
        }

    static member StartChild
        (computation: Async2<'T>, ?millisecondsTimeout: int)
        : Async2<Async2<'T>> =
            async2 {
                let! ct = CurrentCancellationToken

                match millisecondsTimeout with
                | None
                | Some Timeout.Infinite ->
                    let started = computation |> startOnThreadPool ct
                    return async2 {
                        return! started
                    }
                | Some timeout ->
                    // A timeout cancels the child, possibly after it finished, so its source is
                    // never disposed; only the link to the parent token is dropped once it finishes.
                    let childCancellation = new CancellationTokenSource()
                    let link = ct.Register(fun () -> childCancellation.Cancel())
                    let started = computation |> startOnThreadPool childCancellation.Token
                    started |> onCompleted (fun _ -> link.Dispose())
                    return awaitChildWithTimeout childCancellation started timeout
            }

    static member Parallel(computations: seq<Async2<'T>>) : Async2<'T array> =
        Async2.Parallel(computations, ?maxDegreeOfParallelism = None)

    static member Parallel
        (computations: seq<Async2<'T>>, ?maxDegreeOfParallelism: int)
        : Async2<'T array> =
        let computations = computations |> Seq.toArray
        let maxDegreeOfParallelism = defaultArg maxDegreeOfParallelism (max 1 computations.Length)

        if maxDegreeOfParallelism < 1 then
            invalidArg "maxDegreeOfParallelism" (sprintf "maxDegreeOfParallelism must be positive, was %d" maxDegreeOfParallelism)

        async2 {
            let results = Array.zeroCreate<'T> computations.Length
            let lastStarted = ref -1

            let! _ =
                runWorkers (fun scope ->
                    Array.init (min computations.Length maxDegreeOfParallelism) (fun _ ->
                        startWorker scope (fun ctx ->
                            let mutable index = Interlocked.Increment &lastStarted.contents

                            while index < computations.Length && not scope.IsCancellationRequested do
                                results[index] <- awaitNested ctx computations[index]
                                index <- Interlocked.Increment &lastStarted.contents)))

            return results
        }

    static member Sequential(computations: seq<Async2<'T>>) : Async2<'T array> =
        async2 {
            let results = ResizeArray()

            for c in computations do
                let! r = c
                results.Add r

            return results.ToArray()
        }

    static member Choice(computations: seq<Async2<'T option>>) : Async2<'T option> =
        let computations = computations |> Seq.toArray
        async2 {
            // The first child that returns Some or fails settles the scope and cancels the other children. As in
            // FSharp.Core, a child that fails after the cancellation does not change the outcome.
            let! outcome =
                runWorkers (fun scope ->
                    computations
                    |> Array.map (fun computation ->
                        startWorker scope (fun ctx ->
                            match awaitNested ctx computation with
                            | Some _ as found -> scope.Settle found
                            | None -> ())))

            return
                match outcome with
                | null -> None
                | found -> found :?> 'T option
        }

    static member SwitchToNewThread() : Async2<unit> =
        async2 {
            let! ct = CurrentCancellationToken
            do!
                Task.Factory.StartNew(
                    Action(fun () -> ()),
                    ct,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default
                )
        }

    static member SwitchToThreadPool() : Async2<unit> =
        async2 {
            let! ct = CurrentCancellationToken
            do! Task.Run(Action(fun () -> ()), ct)
        }

    static member FromContinuations
        (callback: ('T -> unit) * (exn -> unit) * (OperationCanceledException -> unit) -> unit)
        : Async2<'T> =
        async2 {
            let! ct = CurrentCancellationToken
            use completion = new OnceCompletion<'T>()
            completion.RegisterCancellation(ct, ignore)

            // Only the first continuation, or cancellation, completes the computation.
            callback (
                completion.SetResult,
                completion.SetException,
                (fun error -> completion.SetCanceled error.CancellationToken)
            )

            return! completion.Task
        }

    static member AwaitTask(task: Task<'T>) : Async2<'T> =
        Async2(fun _ -> task)

    static member AwaitTask(task: Task) : Async2<unit> =
        async2 { return! task }

    static member Await(task: Task<'T>) : Async2<'T> =
        Async2(fun _ -> task)

    static member Await(task: Task) : Async2<unit> =
        async2 { return! task }

    static member Await(task: ValueTask<'T>) : Async2<'T> =
        async2 { return! task }

    static member Await(task: ValueTask) : Async2<unit> =
        async2 { return! task }

    static member StartTaskImmediate(createTask: CancellationToken -> Task<'T>) : Async2<'T> =
        async2 { let! ct = CurrentCancellationToken in return! createTask ct }

    static member StartTaskImmediate(createTask: CancellationToken -> Task) : Async2<unit> =
        async2 { let! ct = CurrentCancellationToken in return! createTask ct }

    static member StartTaskImmediate(createTask: CancellationToken -> ValueTask<'T>) : Async2<'T> =
        async2 { let! ct = CurrentCancellationToken in return! createTask ct }

    static member StartTaskImmediate(createTask: CancellationToken -> ValueTask) : Async2<unit> =
        async2 { let! ct = CurrentCancellationToken in return! createTask ct }

    static member Sleep(millisecondsDueTime: int) : Async2<unit> =
        async2 {
            let! ct = CurrentCancellationToken
            return! Task.Delay(millisecondsDueTime, ct)
        }

    static member Sleep(dueTime: TimeSpan) : Async2<unit> =
        async2 {
            let! ct = CurrentCancellationToken
            return! Task.Delay(dueTime, ct)
        }

    static member AwaitWaitHandle(waitHandle: WaitHandle, ?millisecondsTimeout: int) : Async2<bool> =
        async2 {
            let! ct = CurrentCancellationToken

            use completion = new OnceCompletion<bool>()
            completion.RegisterCancellation(ct, ignore)

            let callback = WaitOrTimerCallback(fun _ timedOut -> completion.SetResult(not timedOut))

            let handle =
                ThreadPool.RegisterWaitForSingleObject(waitHandle, callback, null, defaultArg millisecondsTimeout Timeout.Infinite, true)

            try
                return! completion.Task
            finally
                handle.Unregister null |> ignore
        }

    static member AwaitIAsyncResult(iar: IAsyncResult, ?millisecondsTimeout: int) : Async2<bool> =
        Async2.AwaitWaitHandle(iar.AsyncWaitHandle, ?millisecondsTimeout = millisecondsTimeout)

    static member FromBeginEnd
        (
            beginAction: AsyncCallback * obj -> IAsyncResult,
            endAction: IAsyncResult -> 'T,
            ?cancelAction: unit -> unit
        )
        : Async2<'T> =
        async2 {
            let! ct = CurrentCancellationToken
            use completion = new OnceCompletion<'T>()
            completion.RegisterCancellation(ct, fun () -> runCancelAction cancelAction)

            let callback =
                AsyncCallback(fun iar ->
                    if not iar.CompletedSynchronously && completion.TryClaim() then
                        completion.Complete(fun () -> endAction iar))

            let iar = beginAction (callback, null)

            if iar.CompletedSynchronously then
                completion.TryClaim() |> ignore
                return endAction iar
            else
                return! completion.Task
        }

    static member FromBeginEnd
        (
            arg: 'Arg1,
            beginAction: 'Arg1 * AsyncCallback * obj -> IAsyncResult,
            endAction: IAsyncResult -> 'T,
            ?cancelAction: unit -> unit
        )
        : Async2<'T> =
        Async2.FromBeginEnd((fun (callback, state) -> beginAction (arg, callback, state)), endAction, ?cancelAction = cancelAction)

    static member FromBeginEnd
        (
            arg1: 'Arg1,
            arg2: 'Arg2,
            beginAction: 'Arg1 * 'Arg2 * AsyncCallback * obj -> IAsyncResult,
            endAction: IAsyncResult -> 'T,
            ?cancelAction: unit -> unit
        )
        : Async2<'T> =
        Async2.FromBeginEnd(
            (fun (callback, state) -> beginAction (arg1, arg2, callback, state)),
            endAction,
            ?cancelAction = cancelAction
        )

    static member FromBeginEnd
        (
            arg1: 'Arg1,
            arg2: 'Arg2,
            arg3: 'Arg3,
            beginAction: 'Arg1 * 'Arg2 * 'Arg3 * AsyncCallback * obj -> IAsyncResult,
            endAction: IAsyncResult -> 'T,
            ?cancelAction: unit -> unit
        )
        : Async2<'T> =
        Async2.FromBeginEnd(
            (fun (callback, state) -> beginAction (arg1, arg2, arg3, callback, state)),
            endAction,
            ?cancelAction = cancelAction
        )

    static member AwaitEvent(event: IEvent<'Delegate, 'T>, ?cancelAction: unit -> unit) : Async2<'T> =
        async2 {
            let! ct = CurrentCancellationToken
            use completion = new OnceCompletion<'T>()
            let handler = ref Unchecked.defaultof<'Delegate>

            handler.Value <-
                FuncDelegate<'T>.Create<'Delegate>(fun args ->
                    if completion.TryClaim() then
                        event.RemoveHandler handler.Value
                        completion.Complete(fun () -> args))

            completion.RegisterCancellation(ct, fun () ->
                event.RemoveHandler handler.Value
                runCancelAction cancelAction)

            event.AddHandler handler.Value

            // Cancellation may have run before the handler was added.
            if completion.IsClaimed then
                event.RemoveHandler handler.Value

            return! completion.Task
        }

    static member AsBeginEnd<'Arg, 'T>
        (computation: 'Arg -> Async2<'T>)
        : ('Arg * AsyncCallback * objnull -> IAsyncResult) * (IAsyncResult -> 'T) * (IAsyncResult -> unit) =
        let beginAction (arg: 'Arg, callback: AsyncCallback, state: objnull) =
            let cancellation = new CancellationTokenSource()
            let task = Async2.StartAsTask(computation arg, cancellationToken = cancellation.Token)
            let result = BeginEndResult<'T>(task, cancellation, state)

            if not (isNull callback) then
                task |> onCompleted (fun _ -> callback.Invoke result)

            result :> IAsyncResult

        let endAction (result: IAsyncResult) =
            (result :?> BeginEndResult<'T>).Task.GetAwaiter().GetResult()

        let cancelAction (result: IAsyncResult) =
            (result :?> BeginEndResult<'T>).Cancel()

        beginAction, endAction, cancelAction

    static member Ignore(computation: Async2<'T>) : Async2<unit> =
        async2 {
            let! _ = computation
            return ()
        }

    static member StartWithContinuations
        (
            computation: Async2<'T>,
            continuation: 'T -> unit,
            exceptionContinuation: exn -> unit,
            cancellationContinuation: OperationCanceledException -> unit,
            ?cancellationToken: CancellationToken
        ) =
        let cancellationToken = getToken cancellationToken
        let task = computation |> startIsolated cancellationToken

        let invoke () =
            let result =
                try
                    Choice1Of2(task.GetAwaiter().GetResult())
                with error ->
                    Choice2Of2 error

            match result with
            | Choice1Of2 value ->
                continuation value
            | Choice2Of2 (:? OperationCanceledException as error) ->
                cancellationContinuation error
            | Choice2Of2 error ->
                exceptionContinuation error

        if task.IsCompleted then
            invoke ()
        else
            task |> onCompleted (fun _ -> invoke ())

    static member StartImmediate(computation: Async2<unit>, ?cancellationToken: CancellationToken) =
        let ct = getToken cancellationToken
        computation |> startIsolated ct |> ignore

    static member StartImmediateAsTask(computation: Async2<'T>, ?cancellationToken: CancellationToken) =
        let ct = getToken cancellationToken
        computation |> startIsolated ct

[<AutoOpen>]
module Async2TaskLikeExtensions =
    // Prefer the SRTP sources while the concrete awaitable type is still unknown.
    open Async2BuilderAwaitableExtensions

    type Async2 with
        [<NoEagerConstraintApplication>]
        static member inline Await(task: AwaitableHelpers.Awaitable<_, _, _>)
            : Async2<'T> = async2 { return! task }

        [<NoEagerConstraintApplication>]
        static member inline StartTaskImmediate
            (createTask: AwaitableHelpers.CancellableAwaitable<_, _, _>)
            : Async2<'T> = async2 { return! createTask }

/// The `Async2` forms of the `Stream`, `WebRequest` and `WebClient` extensions of FSharp.Core. They have the same
/// names, so they hide the FSharp.Core forms in a file that opens this module. This module does not open
/// automatically, so `async` code that uses the FSharp.Core forms continues to compile.
module Async2Extensions =
    type Stream with
        member stream.AsyncRead(buffer: byte array, ?offset: int, ?count: int) =
            let offset = defaultArg offset 0
            let count = defaultArg count (buffer.Length - offset)
            Async2.StartTaskImmediate(fun ct -> stream.ReadAsync(buffer, offset, count, ct))

        /// Like FSharp.Core, reads until it has `count` bytes and raises `EndOfStreamException` if the stream ends first.
        member stream.AsyncRead(count: int) =
            async2 {
                let! ct = CurrentCancellationToken
                let buffer = Array.zeroCreate<byte> count
                do! stream.ReadExactlyAsync(buffer, 0, count, ct)
                return buffer
            }

        member stream.AsyncWrite(buffer: byte array, ?offset: int, ?count: int) =
            let offset = defaultArg offset 0
            let count = defaultArg count (buffer.Length - offset)
            Async2.StartTaskImmediate(fun ct -> stream.WriteAsync(buffer, offset, count, ct))

    type WebRequest with
        member request.AsyncGetResponse() =
            Async2.StartTaskImmediate(fun _ -> request.GetResponseAsync())

    type WebClient with
        member client.AsyncDownloadString(address: Uri) =
            Async2.StartTaskImmediate(fun _ -> client.DownloadStringTaskAsync(address))

        member client.AsyncDownloadData(address: Uri) =
            Async2.StartTaskImmediate(fun _ -> client.DownloadDataTaskAsync(address))

        member client.AsyncDownloadFile(address: Uri, fileName: string) =
            Async2.StartTaskImmediate(fun _ -> client.DownloadFileTaskAsync(address, fileName))

[<CompilationRepresentation(CompilationRepresentationFlags.ModuleSuffix)>]
module Async2 =
    [<CompiledName("Result")>]
    let inline result (value: 'T) : Async2<'T> = async2 { return value }

    [<CompiledName("Map")>]
    let inline map ([<InlineIfLambda>] mapping: 'T -> 'U) (computation: Async2<'T>) : Async2<'U> =
        async2 {
            let! result = computation
            return mapping result
        }

    [<CompiledName("Bind")>]
    let inline bind ([<InlineIfLambda>] binder: 'T -> Async2<'U>) (computation: Async2<'T>) : Async2<'U> =
        async2 {
            let! result = computation
            return! binder result
        }

    [<CompiledName("Ignore")>]
    [<RequiresExplicitTypeArguments>]
    let inline ignore<'T> (computation: Async2<'T>) : Async2<unit> =
        Async2.Ignore computation

    [<CompiledName("CatchWith")>]
    let catchWith (handler: exn -> 'T) (computation: Async2<'T>) : Async2<'T> =
        async2 {
            try 
                let! result = computation
                return result
            with error ->
                return handler error
        }

    [<CompiledName("Catch")>]
    let catch (computation: Async2<'T>) : Async2<Result<'T, exn>> =
        async2 {
            try
                let! result = computation
                return Ok result
            with
            | error when not (error :? OperationCanceledException) ->
                return Error error
        }

    [<CompiledName("Empty")>]
    let empty : Async2<unit> =
        async2 { return () }

    [<CompiledName("SequentialDo")>]
    let sequentialDo (computations: seq<Async2<unit>>) : Async2<unit> =
        async2 {
            for computation in computations do
                do! computation
        }

    [<CompiledName("ParallelLimit")>]
    let parallelLimit
        (maxDegreeOfParallelism: int)
        (computations: seq<Async2<'T>>)
        : Async2<'T array> =
        Async2.Parallel(computations, maxDegreeOfParallelism = maxDegreeOfParallelism)

    [<CompiledName("ParallelDoLimit")>]
    let parallelDoLimit (maxDegreeOfParallelism: int) (computations: seq<Async2<unit>>) : Async2<unit> =
        parallelLimit maxDegreeOfParallelism computations |> Async2.Ignore
