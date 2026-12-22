namespace FSharp.Control.Async2.Tests

open System
open System.Threading
open System.Threading.Tasks
open System.Threading.Tasks.Sources
open Xunit
open Microsoft.FSharp.Control

module AsyncCompilerRegressionTests =

    let rec private wrapToQueueDepth depth (computation: Async2<'T>) =
        if depth = 0 then
            computation
        else
            let inner = wrapToQueueDepth (depth - 1) computation
            Async2<'T>(fun ctx -> inner.StartIsolated ctx.CancellationToken)

    type private SingleUseSource<'T>() =
        let mutable source = ManualResetValueTaskSourceCore<'T>()
        let mutable reads = 0

        member _.Reads = reads
        member _.SetResult value = source.SetResult value
        member _.SetException error = source.SetException error
        member this.ValueTask = ValueTask<'T>(this, source.Version)

        interface IValueTaskSource<'T> with
            member _.GetResult token =
                if Interlocked.Increment(&reads) <> 1 then
                    invalidOp "ValueTask was consumed more than once."
                source.GetResult token
            member _.GetStatus token = source.GetStatus token
            member _.OnCompleted(continuation, state, token, flags) =
                source.OnCompleted(continuation, state, token, flags)

    [<Theory>]
    [<InlineData(true, 0)>]
    [<InlineData(false, 0)>]
    [<InlineData(true, 1)>]
    [<InlineData(false, 1)>]
    [<InlineData(true, 2)>]
    [<InlineData(false, 2)>]
    let ``Queued starts consume ValueTask sources once and preserve outcomes`` completed outcome =
        let source = SingleUseSource<int>()
        let failure = InvalidOperationException("child failed")
        use cancellation = new CancellationTokenSource()
        cancellation.Cancel()
        let finish () =
            match outcome with
            | 0 -> source.SetResult 42
            | 1 -> source.SetException failure
            | _ -> source.SetException(OperationCanceledException(cancellation.Token))

        if completed then finish ()
        let child = Async2<int>(fun _ -> source.ValueTask.AsTask()) |> wrapToQueueDepth 130
        let parent = async2 { return! child }
        let running = parent.StartIsolated CancellationToken.None

        if not completed then
            Assert.False(running.IsCompleted)
            // Exercise completion on a different thread from the queued start.
            Task.Run(Action finish).GetAwaiter().GetResult()

        let bounded = running.WaitAsync(TimeSpan.FromSeconds 5.0)
        match outcome with
        | 0 -> Assert.Equal(42, bounded.GetAwaiter().GetResult())
        | 1 ->
            let actual = Assert.Throws<InvalidOperationException>(fun () -> bounded.GetAwaiter().GetResult() |> ignore)
            Assert.Same(failure, actual)
        | _ ->
            let actual = Assert.ThrowsAny<OperationCanceledException>(fun () -> bounded.GetAwaiter().GetResult() |> ignore)
            Assert.Equal(cancellation.Token, actual.CancellationToken)
            Assert.True(running.IsCanceled)
        Assert.Equal(1, source.Reads)

    [<Theory>]
    [<InlineData(true)>]
    [<InlineData(false)>]
    let ``StartWithContinuations consumes ValueTask once and flows caller context`` completed =
        let source = SingleUseSource<int>()
        let local = AsyncLocal<string>()
        let observed = TaskCompletionSource<struct (int * string)>(TaskCreationOptions.RunContinuationsAsynchronously)
        local.Value <- "caller"
        if completed then source.SetResult 42

        Async2.StartWithContinuations(
            (Async2<int>(fun _ -> source.ValueTask.AsTask()) |> wrapToQueueDepth 130),
            (fun value -> observed.SetResult(struct (value, local.Value))),
            observed.SetException,
            (fun error -> observed.SetException error))

        local.Value <- "outside"
        if not completed then
            Assert.False(observed.Task.IsCompleted)
            Task.Run(fun () -> source.SetResult 42).GetAwaiter().GetResult()

        let struct (value, context) = observed.Task.WaitAsync(TimeSpan.FromSeconds 5.0).GetAwaiter().GetResult()
        Assert.Equal(42, value)
        Assert.Equal("caller", context)
        Assert.Equal(1, source.Reads)

    [<Fact>]
    let ``Queued starts propagate synchronous factory failures`` () =
        let failure = InvalidOperationException("factory failed")
        let child = Async2<int>(fun _ -> raise failure) |> wrapToQueueDepth 130
        let parent = async2 { return! child }
        let running = parent.StartIsolated CancellationToken.None
        let actual = Assert.Throws<InvalidOperationException>(fun () -> running.GetAwaiter().GetResult() |> ignore)
        Assert.Same(failure, actual)

    [<Fact>]
    let ``Inline starts return synchronous factory failures as Task failures`` () =
        let failure = InvalidOperationException("factory failed")
        let child = Async2<int>(fun _ -> raise failure)
        let parent = async2 { return! child }
        let running = parent.StartIsolated CancellationToken.None
        let actual = Assert.Throws<InvalidOperationException>(fun () -> running.GetAwaiter().GetResult() |> ignore)
        Assert.Same(failure, actual)

    [<Theory>]
    [<InlineData(true)>]
    [<InlineData(false)>]
    let ``Queued starts propagate ValueTask status and registration failures`` failStatus =
        let failure = InvalidOperationException("source failed")
        let source =
            { new IValueTaskSource<int> with
                member _.GetResult _ = invalidOp "Failed source must not be consumed."
                member _.GetStatus _ =
                    if failStatus then raise failure
                    ValueTaskSourceStatus.Pending
                member _.OnCompleted(_, _, _, _) = raise failure }
        let child = Async2<int>(fun _ -> ValueTask<int>(source, 0s).AsTask()) |> wrapToQueueDepth 130
        let parent = async2 { return! child }
        let running = parent.StartIsolated CancellationToken.None
        let actual = Assert.Throws<InvalidOperationException>(fun () -> running.GetAwaiter().GetResult() |> ignore)
        Assert.Same(failure, actual)

    [<Fact>]
    let ``Queued starts preserve parent and child execution contexts`` () =
        let local = AsyncLocal<string>()
        let child =
            wrapToQueueDepth 130 (async2 {
                Assert.Equal("parent", local.Value)
                local.Value <- "child"
                do! Task.Yield()
                Assert.Equal("child", local.Value)
                return 42
            })
        let parent = async2 {
            local.Value <- "parent"
            let! result = child
            Assert.Equal("parent", local.Value)
            return result
        }
        Assert.Equal(42, (parent.StartIsolated CancellationToken.None).GetAwaiter().GetResult())

    [<Fact>]
    let ``Synchronous recursion and completion remain stack safe`` () =
        let mutable finalized = 0
        let rec loop depth = async2 {
            try
                if depth = 0 then
                    return 42
                else
                    let! result = loop (depth - 1)
                    return result + 1
            finally
                finalized <- finalized + 1
        }
        Assert.Equal(50_042, Async2.RunSynchronouslyImmediate(loop 50_000))
        Assert.Equal(50_001, finalized)

    [<Fact>]
    let ``StartChild result can be consumed repeatedly`` () =
        let result =
            async2 {
                let! child = Async2.StartChild(async2 {
                    do! Async2.Sleep 1
                    return 27
                })
                return! Async2.Parallel [ child; child; child; child ]
            }
            |> Async2.RunSynchronously

        Assert.Equal([| 27; 27; 27; 27 |], result)

    [<Fact>]
    let ``StartChild starts before its result is awaited`` () =
        let started = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
        let child =
            async2 {
                let! running = Async2.StartChild(async2 {
                    started.SetResult(())
                    return 42
                })
                do! started.Task.WaitAsync(TimeSpan.FromSeconds 2.0)
                return! running
            }
        Assert.Equal(42, Async2.RunSynchronously child)

    [<Fact>]
    let ``Joining StartChild propagates a sibling failure`` () =
        let join (first: Async2<'T>) (second: Async2<'U>) =
            async2 {
                let! firstChild = Async2.StartChild first
                let! secondChild = Async2.StartChild second
                let! firstResult = firstChild
                let! secondResult = secondChild
                return firstResult, secondResult
            }

        let result =
            try
                Async2.RunSynchronously(
                    join
                        (async2 {
                            do! Async2.Sleep 30
                            failwith "fail"
                            return 6
                        })
                        (async2 {
                            do! Async2.Sleep 30
                            return 4
                        })
                )
            with _ ->
                0, 0

        Assert.Equal((0, 0), result)

    [<Fact>]
    let ``StartChild can be run after its parent returns`` () =
        let child = Async2.StartChild(async2 { return 5 }) |> Async2.RunSynchronously
        Assert.Equal(5, child |> Async2.RunSynchronously)

    [<Fact>]
    let ``Deep StartChild chains do not overflow the stack`` () =
        let rec loop remaining =
            async2 {
                if remaining = 0 then
                    return 0
                else
                    let! child = Async2.StartChild(async2 { return remaining })
                    let! _ = child
                    return! loop (remaining - 1)
            }

        Assert.Equal(0, Async2.RunSynchronously(loop 10_000))

    [<Fact>]
    let ``Recursive computations unwind handlers and finalizers without overflowing the stack`` () =
        let mutable finalized = 0
        let mutable iterations = 0

        let rec loop remaining =
            async2 {
                try
                    iterations <- iterations + 1
                    try
                        do! Task.Yield()
                        if remaining = 1_000 then
                            failwith "boom"
                        if remaining = 0 then
                            return 42
                        else
                            return! loop (remaining - 1)
                    with error when remaining = 20_000 ->
                        return 99
                finally
                    finalized <- finalized + 1
            }

        let result = Async2.RunSynchronously(loop 50_000)

        Assert.Equal(99, result)
        Assert.Equal(iterations, finalized)

    [<Fact>]
    let ``Immediate entry points drain nested work in a running trampoline`` () =
        let nested = async2 {
            do! Async2.FromContinuations(fun (success, _, _) -> success())
        }

        let parent = async2 {
            do! Async2.FromContinuations(fun (success, _, _) ->
                let mutable immediate = false
                let mutable continued = false

                Async2.StartImmediate(async2 {
                    do! nested
                    immediate <- true
                })

                Async2.StartWithContinuations(
                    nested,
                    (fun () -> continued <- true),
                    (fun error -> raise error),
                    (fun error -> raise error)
                )

                Assert.True(immediate, "StartImmediate deferred work to the enclosing trampoline")
                Assert.True(continued, "StartWithContinuations deferred work to the enclosing trampoline")
                success())
        }

        Async2.RunSynchronouslyImmediate parent

module AsyncCompatibilityTests =

    [<Fact>]
    let ``RunSynchronously with timeout preserves a computation failure`` () =
        let failure = InvalidOperationException("boom")
        let computation = async2 { return raise failure }

        let actual =
            Assert.Throws<InvalidOperationException>(fun () ->
                Async2.RunSynchronously(computation, timeout = 1000) |> ignore)

        Assert.Same(failure, actual)

    [<Fact>]
    let ``RunSynchronously ignores timeout for an explicit cancellable token`` () =
        use cts = new CancellationTokenSource()
        let computation = async2 {
            do! Async2.Sleep 50
            return 42
        }

        Assert.Equal(42, Async2.RunSynchronously(computation, timeout = 1, cancellationToken = cts.Token))

    [<Fact>]
    let ``RunSynchronously waits for timeout cancellation to unwind`` () =
        use started = new ManualResetEventSlim(false)
        use finished = new ManualResetEventSlim(false)
        let computation = async2 {
            try
                started.Set()
                do! Async2.Sleep 10_000
            finally
                finished.Set()
        }

        Assert.Throws<TimeoutException>(fun () ->
            Async2.RunSynchronously(computation, timeout = 500)) |> ignore
        Assert.True(started.IsSet, "Computation did not start before timeout")
        Assert.True(finished.IsSet, "Timed-out computation was still running")

    [<Fact>]
    let ``Parallel of empty sequence returns empty array`` () =
        Assert.Empty(Async2.RunSynchronously(Async2.Parallel(Seq.empty<Async2<int>>)))

    [<Fact>]
    let ``Parallel waits for started children after parent cancellation`` () =
        use cts = new CancellationTokenSource()
        use started = new ManualResetEventSlim(false)
        use unwinding = new ManualResetEventSlim(false)
        use allowFinish = new ManualResetEventSlim(false)
        use finished = new ManualResetEventSlim(false)
        let child = async2 {
            try
                started.Set()
                do! Async2.Sleep 10_000
            finally
                unwinding.Set()
                allowFinish.Wait(5000) |> ignore
                finished.Set()
        }
        let computation = Async2.Parallel([ child; async2 { do! Async2.Sleep 10_000 } ], 1)
        let running = Async2.StartAsTask(computation, cancellationToken = cts.Token)

        Assert.True(started.Wait(5000), "Child did not start")
        let cancellation = Task.Run(fun () -> cts.Cancel())
        try
            Assert.True(unwinding.Wait(5000), "Child did not begin unwinding")
            Assert.False(running.IsCompleted, "Parallel finished before its started child unwound")
        finally
            allowFinish.Set()

        cancellation.GetAwaiter().GetResult()
        Assert.ThrowsAny<OperationCanceledException>(fun () -> running.GetAwaiter().GetResult() |> ignore)
        |> ignore
        Assert.True(finished.IsSet, "Parallel finished before its started child unwound")

    [<Fact>]
    let ``Parallel waits for children cancelled while it is still starting workers`` () =
        // The first child cancels the parent while Parallel is still starting the other workers,
        // before it has begun awaiting them.
        for _ in 1 .. 20 do
            use cts = new CancellationTokenSource()
            let mutable unwinding = 0
            let child = async2 {
                Interlocked.Increment(&unwinding) |> ignore
                try
                    cts.Cancel()
                    do! Async2.Sleep 10_000
                finally
                    Thread.Sleep 20
                    Interlocked.Decrement(&unwinding) |> ignore
            }
            let computation = Async2.Parallel(Array.replicate 64 child)
            let running = Async2.StartAsTask(computation, cancellationToken = cts.Token)

            Assert.ThrowsAny<OperationCanceledException>(fun () -> running.GetAwaiter().GetResult() |> ignore)
            |> ignore
            Assert.Equal(0, Volatile.Read(&unwinding))

    [<Fact>]
    let ``Choice waits for children cancelled while it is still starting workers`` () =
        for _ in 1 .. 20 do
            use cts = new CancellationTokenSource()
            let mutable unwinding = 0
            let child = async2 {
                Interlocked.Increment(&unwinding) |> ignore
                try
                    cts.Cancel()
                    do! Async2.Sleep 10_000
                    return None
                finally
                    Thread.Sleep 20
                    Interlocked.Decrement(&unwinding) |> ignore
            }
            let computation : Async2<int option> = Async2.Choice(Array.replicate 64 child)
            let running = Async2.StartAsTask(computation, cancellationToken = cts.Token)

            Assert.ThrowsAny<OperationCanceledException>(fun () -> running.GetAwaiter().GetResult() |> ignore)
            |> ignore
            Assert.Equal(0, Volatile.Read(&unwinding))

    [<Fact>]
    let ``Choice cancels its siblings when one returns Some`` () =
        use started = new ManualResetEventSlim(false)
        use canceled = new ManualResetEventSlim(false)
        let sibling = async2 {
            let! ct = Async2.CancellationToken
            use _registration = ct.Register(fun () -> canceled.Set())
            started.Set()
            do! Async2.Sleep 10_000
            return None
        }
        let winner = async2 {
            do! Task.Run(fun () -> started.Wait())
            return Some 42
        }

        Assert.Equal(Some 42, Async2.RunSynchronously(Async2.Choice [ sibling; winner ]))
        Assert.True(canceled.Wait(1000), "Choice did not cancel the losing computation")

    [<Fact>]
    let ``Choice raises the failure of a child that fails before any child returns Some`` () =
        let failure = InvalidOperationException "child failed"
        let failing = async2 {
            do! Task.Yield()
            return raise failure
        }
        let slow = async2 {
            do! Async2.Sleep 10_000
            return Some 1
        }

        let actual =
            Assert.Throws<InvalidOperationException>(fun () ->
                Async2.RunSynchronously(Async2.Choice [ slow; failing ]) |> ignore)
        Assert.Same(failure, actual)

    [<Fact>]
    let ``Choice ignores a child that fails after another child returns Some`` () =
        let lateFailure = async2 {
            let! ct = CurrentCancellationToken
            do! Task.Delay(Timeout.Infinite, ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing)
            return raise (InvalidOperationException "late failure")
        }
        let winner = async2 { return Some 42 }

        Assert.Equal(Some 42, Async2.RunSynchronously(Async2.Choice [ lateFailure; winner ]))

    let rec private tailCountDown (n: int) : Async2<int> = async2 {
        if n = 0 then return 0 else return! tailCountDown (n - 1)
    }

    let rec private tailEven (n: int) : Async2<bool> = async2 {
        if n = 0 then return true else return! tailOdd (n - 1)
    }
    and private tailOdd (n: int) : Async2<bool> = async2 {
        if n = 0 then return false else return! tailEven (n - 1)
    }

    [<Fact>]
    let ``Deep tail recursion completes`` () =
        Assert.Equal(0, Async2.RunSynchronously(tailCountDown 1_000_000))

    [<Fact>]
    let ``Mutual tail recursion completes`` () =
        Assert.True(Async2.RunSynchronously(tailEven 1_000_000))

    [<Fact>]
    let ``Tail call result flows from the last computation`` () =
        let leaf = async2 { return 42 }
        let middle = async2 { return! leaf }
        let root = async2 { return! middle }
        Assert.Equal(42, Async2.RunSynchronously root)

    [<Fact>]
    let ``Tail call propagates exceptions`` () =
        let failure = InvalidOperationException("boom")
        let leaf = async2 {
            if true then raise failure
            return 0
        }
        let middle = async2 { return! leaf }
        let root = async2 { return! middle }
        let actual = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously root |> ignore)
        Assert.Same(failure, actual)

    [<Fact>]
    let ``Tail call inside try-finally runs finally after the callee`` () =
        let log = System.Collections.Generic.List<string>()
        let leaf = async2 {
            log.Add "leaf"
            return 1
        }
        let root = async2 {
            try
                return! leaf
            finally
                log.Add "finally"
        }
        Assert.Equal(1, Async2.RunSynchronously root)
        Assert.Equal<string list>([ "leaf"; "finally" ], List.ofSeq log)

    [<Fact>]
    let ``Tail call inside try-with catches callee exceptions`` () =
        let leaf = async2 {
            if true then failwith "x"
            return 0
        }
        let root = async2 {
            try
                return! leaf
            with _ -> return -1
        }
        Assert.Equal(-1, Async2.RunSynchronously root)

    [<Fact>]
    let ``Tail call through a custom Async2 value works`` () =
        let custom = Async2<int>(fun _ -> Task.FromResult(7))
        let middle = async2 { return! custom }
        let root = async2 { return! middle }
        Assert.Equal(7, Async2.RunSynchronously root)

    [<Fact>]
    let ``Tail call after awaits in callee and caller works`` () =
        let leaf = async2 {
            do! Async2.Sleep 5
            return 3
        }
        let middle = async2 {
            do! Async2.Sleep 5
            return! leaf
        }
        let root = async2 {
            do! Async2.Sleep 5
            return! middle
        }
        Assert.Equal(3, Async2.RunSynchronously root)

    [<Fact>]
    let ``Tail call observes cancellation`` () =
        use cts = new CancellationTokenSource()
        let leaf = async2 {
            cts.Cancel()
            do! Async2.Sleep 5000
            return 1
        }
        let root = async2 { return! leaf }
        Assert.ThrowsAny<OperationCanceledException>(fun () ->
            Async2.RunSynchronously(root, cancellationToken = cts.Token) |> ignore)
        |> ignore

    [<Fact>]
    let ``Tail call in a handler of a tail-called frame runs in constant stack`` () =
        let mutable attempts = 0
        let rec retry remaining =
            async2 {
                try
                    attempts <- attempts + 1
                    if remaining > 0 then failwith "retry"
                    return remaining
                with _ when remaining > 0 ->
                    return! retry (remaining - 1)
            }
        // `root` owns the tail loop, so every `retry` frame runs with a tail box.
        let root = async2 { return! retry 100_000 }
        Assert.Equal(0, Async2.RunSynchronously root)
        Assert.Equal(100_001, attempts)

    [<Fact>]
    let ``Tail call inside try-finally of a tail-called frame runs finally after the callee`` () =
        let log = System.Collections.Generic.List<string>()
        let leaf = async2 {
            log.Add "leaf"
            return 1
        }
        let middle = async2 {
            try
                return! leaf
            finally
                log.Add "finally"
        }
        let root = async2 { return! middle }
        Assert.Equal(1, Async2.RunSynchronously root)
        Assert.Equal<string list>([ "leaf"; "finally" ], List.ofSeq log)

    [<Fact>]
    let ``Tail call inside use of a tail-called frame disposes after the callee`` () =
        let log = System.Collections.Generic.List<string>()
        let leaf = async2 {
            log.Add "leaf"
            return 1
        }
        let middle = async2 {
            use _ = { new IDisposable with member _.Dispose() = log.Add "dispose" }
            return! leaf
        }
        let root = async2 { return! middle }
        Assert.Equal(1, Async2.RunSynchronously root)
        Assert.Equal<string list>([ "leaf"; "dispose" ], List.ofSeq log)

    [<Fact>]
    let ``Tail call flows the ExecutionContext of the calling frame`` () =
        let local = AsyncLocal<string>()
        let leaf = async2 { return local.Value }
        let middle = async2 {
            local.Value <- "middle"
            return! leaf
        }
        let root = async2 {
            local.Value <- "root"
            return! middle
        }
        Assert.Equal("middle", Async2.RunSynchronously root)

    [<Fact>]
    let ``Tail call flows the ExecutionContext of the calling frame after it resumes`` () =
        let local = AsyncLocal<string>()
        let leaf = async2 { return local.Value }
        let middle = async2 {
            local.Value <- "middle"
            do! Async2.Sleep 5
            return! leaf
        }
        let root = async2 {
            local.Value <- "root"
            return! middle
        }
        Assert.Equal("middle", Async2.RunSynchronously root)

    [<Fact>]
    let ``Tail call does not leak the ExecutionContext of a callee into its caller`` () =
        let local = AsyncLocal<string>()
        let leaf = async2 { return 0 }
        let middle = async2 {
            local.Value <- "middle"
            return! leaf
        }
        let root = async2 {
            local.Value <- "root"
            let! _ = async2 { return! middle }
            return local.Value
        }
        Assert.Equal("root", Async2.RunSynchronously root)

    /// A frame that suppresses the flow of its ExecutionContext and then does a final `return!`. The flow stays
    /// suppressed until the frame finishes, so the callee has to start in that suppressed context.
    let private suppressingTailCall (local: AsyncLocal<string>) (before: Async2<unit>) =
        let leaf = async2 { return local.Value, ExecutionContext.IsFlowSuppressed() }
        let middle = async2 {
            do! before
            local.Value <- "middle"
            ExecutionContext.SuppressFlow() |> ignore
            return! leaf
        }
        async2 {
            local.Value <- "root"
            return! middle
        }

    [<Fact>]
    let ``Tail call keeps the suppressed ExecutionContext of the calling frame`` () =
        let local = AsyncLocal<string>()
        let value, suppressed = Async2.RunSynchronously(suppressingTailCall local (async2 { return () }))
        Assert.Equal("middle", value)
        Assert.True suppressed

    [<Fact>]
    let ``Tail call keeps the suppressed ExecutionContext of the calling frame after it resumes`` () =
        let local = AsyncLocal<string>()
        let value, suppressed = Async2.RunSynchronously(suppressingTailCall local (async2 { do! Task.Yield() }))
        Assert.Equal("middle", value)
        Assert.True suppressed

    /// Each frame suppresses the flow of its ExecutionContext, then does a final `return!`. The last frame returns
    /// the number of frames on the stack.
    let rec private suppressedCountDown (n: int) : Async2<int> = async2 {
        if not (ExecutionContext.IsFlowSuppressed()) then
            ExecutionContext.SuppressFlow() |> ignore

        if n = 0 then
            return Diagnostics.StackTrace().FrameCount
        else
            return! suppressedCountDown (n - 1)
    }

    [<Fact>]
    let ``Tail recursion with suppressed ExecutionContext flow does not grow the stack`` () =
        let shallow = Async2.RunSynchronouslyImmediate(suppressedCountDown 1)
        let deep = Async2.RunSynchronouslyImmediate(suppressedCountDown 1_000)
        Assert.True(deep - shallow < 50, $"The stack grew from {shallow} to {deep} frames")

    /// A SynchronizationContext that runs each posted callback on the thread pool, with itself as the current
    /// context, like a UI context that a frame can leave with `ConfigureAwait(false)`.
    type private PoolContext() =
        inherit SynchronizationContext()

        override this.Post(callback, state) =
            ThreadPool.QueueUserWorkItem(fun _ ->
                SynchronizationContext.SetSynchronizationContext this

                try
                    callback.Invoke state
                finally
                    SynchronizationContext.SetSynchronizationContext null)
            |> ignore

        override this.CreateCopy() = this

    /// Starts `root` under `context` on this thread and waits for its result.
    let private runUnder (context: SynchronizationContext) (root: Async2<'T>) =
        let previous = SynchronizationContext.Current
        SynchronizationContext.SetSynchronizationContext context

        let running =
            try
                Async2.StartImmediateAsTask root
            finally
                SynchronizationContext.SetSynchronizationContext previous

        running.Result

    /// The chain starts under a context. A frame of the chain leaves the context, then does a final `return!`. The
    /// callee has to start where the frame was, as it does without the tail call, and the frame that started the chain
    /// has to resume under the context. Returns whether the callee and that frame ran under the context.
    let private tailCallAfterLeavingContext (before: Async2<unit>) =
        let context = PoolContext()
        let leaf = async2 { return obj.ReferenceEquals(SynchronizationContext.Current, context) }
        let middle = async2 {
            do! Task.Delay(10).ConfigureAwait(false)
            return! leaf
        }
        let root = async2 {
            do! before
            let! leafUnderContext = async2 { return! middle }
            return leafUnderContext, obj.ReferenceEquals(SynchronizationContext.Current, context)
        }
        runUnder context root

    [<Fact>]
    let ``Tail call starts the callee where the calling frame left the SynchronizationContext`` () =
        let leafUnderContext, rootUnderContext = tailCallAfterLeavingContext (async2 { return () })
        Assert.False(leafUnderContext, "The callee went back to the SynchronizationContext")
        Assert.True(rootUnderContext, "The caller of the chain did not resume under the SynchronizationContext")

    [<Fact>]
    let ``Tail call starts the callee where the calling frame left the SynchronizationContext after the start suspended`` () =
        let leafUnderContext, rootUnderContext = tailCallAfterLeavingContext (async2 { do! Task.Yield() })
        Assert.False(leafUnderContext, "The callee went back to the SynchronizationContext")
        Assert.True(rootUnderContext, "The caller of the chain did not resume under the SynchronizationContext")

    /// The chain starts under a context, and a frame of the chain suspends and resumes under it, as a frame on a UI
    /// thread does. The callee of its final `return!` has to start under the context too, as it does without the
    /// tail call. Returns whether the callee ran under the context.
    let private tailCallAfterResumingUnderContext (before: Async2<unit>) =
        let context = PoolContext()
        let leaf = async2 { return obj.ReferenceEquals(SynchronizationContext.Current, context) }
        let middle = async2 {
            do! Task.Delay 10
            return! leaf
        }
        let root = async2 {
            do! before
            return! middle
        }
        runUnder context root

    [<Fact>]
    let ``Tail call starts the callee under the SynchronizationContext that the calling frame resumed under`` () =
        Assert.True(tailCallAfterResumingUnderContext (async2 { return () }), "The callee left the SynchronizationContext")

    [<Fact>]
    let ``Tail call starts the callee under the SynchronizationContext that the calling frame resumed under after the start suspended`` () =
        Assert.True(tailCallAfterResumingUnderContext (async2 { do! Task.Yield() }), "The callee left the SynchronizationContext")

    [<Fact>]
    let ``Tail call starts the callee under the SynchronizationContext that the calling frame installed`` () =
        let installed = PoolContext()
        let outer = SynchronizationContext.Current
        let leaf = async2 { return obj.ReferenceEquals(SynchronizationContext.Current, installed) }
        let middle = async2 {
            SynchronizationContext.SetSynchronizationContext installed
            return! leaf
        }
        let root = async2 {
            let! leafUnderInstalled = async2 { return! middle }
            return leafUnderInstalled, obj.ReferenceEquals(SynchronizationContext.Current, outer)
        }

        try
            let leafUnderInstalled, rootUnderOuter = Async2.RunSynchronouslyImmediate root
            Assert.True(leafUnderInstalled, "The callee did not start under the installed SynchronizationContext")
            Assert.True(rootUnderOuter, "The installed SynchronizationContext leaked into the caller of the chain")
            Assert.Same(outer, SynchronizationContext.Current)
        finally
            SynchronizationContext.SetSynchronizationContext outer

    let rec private yieldingCountDown (n: int) : Async2<int> = async2 {
        do! Task.Yield()
        if n = 0 then return 0 else return! yieldingCountDown (n - 1)
    }

    [<Fact>]
    let ``Deep tail recursion completes when every frame suspends`` () =
        Assert.Equal(0, Async2.RunSynchronously(async2 { return! yieldingCountDown 100_000 }))

    /// Runs a chain of `depth` synchronous nested starts, after `before`, and returns the result and the number of
    /// distinct runs of frames on one thread, on the way down and on the way back up.
    let private deepSynchronousRecursion (before: Async2<unit>) depth =
        let mutable runs = 0
        let mutable lastThread = 0

        let observe () =
            let thread = Environment.CurrentManagedThreadId
            if thread <> lastThread then
                runs <- runs + 1
                lastThread <- thread

        let rec down n : Async2<int> = async2 {
            observe ()
            if n = 0 then
                return 0
            else
                let! rest = down (n - 1)
                observe ()
                return rest + 1
        }

        let result = Async2.RunSynchronouslyImmediate(async2 {
            do! before
            return! down depth
        })

        result, runs

    /// During the synchronous part of a start, deep nested starts bounce to the trampoline of the start, and their
    /// parents resume from it, which keeps the whole recursion on the calling thread.
    [<Fact>]
    let ``Deep synchronous recursion stays on the calling thread before the start suspends`` () =
        let result, runs = deepSynchronousRecursion (async2 { return () }) 100_000
        Assert.Equal(100_000, result)
        Assert.Equal(1, runs)

    /// After the start suspended and resumed on another thread, no trampoline runs below the frames, so deep nested
    /// starts bounce to the thread pool whenever the stack runs low.
    [<Fact>]
    let ``Deep synchronous recursion completes after the start suspended and resumed on another thread`` () =
        let result, _ = deepSynchronousRecursion (async2 { do! Task.Yield() }) 100_000
        Assert.Equal(100_000, result)

    [<Fact>]
    let ``Tail call propagates an exception from a frame that runs after the chain suspended`` () =
        let failure = InvalidOperationException("boom")
        let leaf = async2 {
            do! Task.Yield()
            if true then raise failure
            return 0
        }
        let middle = async2 {
            do! Task.Yield()
            return! leaf
        }
        let root = async2 { return! middle }
        let actual = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously root |> ignore)
        Assert.Same(failure, actual)

    [<Fact>]
    let ``Tail call propagates cancellation from a frame that runs after the chain suspended`` () =
        use cts = new CancellationTokenSource()
        let leaf = async2 {
            do! Task.Yield()
            cts.Cancel()
            do! Async2.Sleep 5000
            return 1
        }
        let middle = async2 {
            do! Task.Yield()
            return! leaf
        }
        let root = async2 { return! middle }
        Assert.ThrowsAny<OperationCanceledException>(fun () ->
            Async2.RunSynchronously(root, cancellationToken = cts.Token) |> ignore)
        |> ignore

    [<Fact>]
    let ``Tail call ends with a pending custom Async2 value after the chain suspended`` () =
        let completion = TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously)
        let custom = Async2<int>(fun _ -> completion.Task)
        let middle = async2 {
            do! Task.Yield()
            return! custom
        }
        let root = async2 { return! middle }
        let running = Async2.StartAsTask root
        Assert.False(running.Wait 50)
        completion.SetResult 9
        Assert.Equal(9, running.Result)

    [<Fact>]
    let ``Tail call after the chain suspended does not leak the ExecutionContext of a callee into its caller`` () =
        let local = AsyncLocal<string>()
        let leaf = async2 {
            do! Task.Yield()
            return 0
        }
        let middle = async2 {
            local.Value <- "middle"
            do! Task.Yield()
            return! leaf
        }
        let root = async2 {
            local.Value <- "root"
            let! _ = async2 { return! middle }
            return local.Value
        }
        Assert.Equal("root", Async2.RunSynchronously root)

    [<Fact>]
    let ``CurrentCancellationToken reads the start token`` () =
        use cts = new CancellationTokenSource()
        let computation = async2 {
            let! ct = CurrentCancellationToken
            let! viaAsync2 = Async2.CancellationToken
            return ct, viaAsync2
        }
        let ct, viaAsync2 = Async2.RunSynchronously(computation, cancellationToken = cts.Token)
        Assert.Equal(cts.Token, ct)
        Assert.Equal(cts.Token, viaAsync2)

    [<Fact>]
    let ``and! binds two Async2 computations`` () =
        let computation = async2 {
            let! a = async2 { return 1 }
            and! b = async2 { return "two" }
            return a, b
        }
        Assert.Equal((1, "two"), Async2.RunSynchronously computation)

    [<Fact>]
    let ``and! binds two Async2 computations that suspend`` () =
        let computation = async2 {
            let! a = async2 {
                do! Task.Yield()
                return 1
            }
            and! b = async2 {
                do! Task.Yield()
                return 2
            }
            return a + b
        }
        Assert.Equal(3, Async2.RunSynchronously computation)

    [<Fact>]
    let ``and! binds an Async2 computation and a task`` () =
        let computation = async2 {
            let! a = async2 { return 1 }
            and! b = Task.FromResult 2
            let! c = Task.FromResult 3
            and! d = async2 { return 4 }
            return a + b + c + d
        }
        Assert.Equal(10, Async2.RunSynchronously computation)

    [<Fact>]
    let ``and! binds two tasks`` () =
        let computation = async2 {
            let! a = Task.Delay(1).ContinueWith(fun _ -> 1)
            and! b = ValueTask<int> 2
            return a + b
        }
        Assert.Equal(3, Async2.RunSynchronously computation)

    [<Fact>]
    let ``and! binds three sources`` () =
        let computation = async2 {
            let! a = async2 { return 1 }
            and! b = async2 {
                do! Task.Yield()
                return 2
            }
            and! c = Task.FromResult 3
            return a + b + c
        }
        Assert.Equal(6, Async2.RunSynchronously computation)

    [<Fact>]
    let ``and! starts its operands from left to right`` () =
        let starts = ResizeArray<string>()
        let operand name value = async2 {
            starts.Add name
            do! Task.Yield()
            return value
        }
        let computation = async2 {
            let! a = operand "a" 1
            and! b = operand "b" 2
            and! c = operand "c" 3
            return a + b + c
        }
        Assert.Equal(6, Async2.RunSynchronously computation)
        Assert.Equal<string list>([ "a"; "b"; "c" ], List.ofSeq starts)

    [<Fact>]
    let ``and! starts both operands before it waits for either`` () =
        let gate = TaskCompletionSource()
        let computation = async2 {
            let! a = async2 {
                // The deadline makes a sequential `and!` fail instead of hang.
                do! gate.Task.WaitAsync(TimeSpan.FromSeconds 10.0)
                return 1
            }
            and! b = async2 {
                gate.SetResult()
                return 2
            }
            return a + b
        }
        Assert.Equal(3, Async2.RunSynchronously computation)

    [<Fact>]
    let ``and! in a loop binds on each iteration`` () =
        let computation = async2 {
            let mutable total = 0
            for i in 1 .. 10 do
                let! a = async2 { return i }
                and! b = async2 { return i }
                total <- total + a + b
            return total
        }
        Assert.Equal(110, Async2.RunSynchronously computation)

    [<Fact>]
    let ``and! propagates the failure of either source`` () =
        let failing = async2 {
            do! Task.Yield()
            return invalidOp "and! failure"
        }
        let left = async2 {
            let! a = failing
            and! b = async2 { return 1 }
            return a + b
        }
        let right = async2 {
            let! a = async2 { return 1 }
            and! b = failing
            return a + b
        }
        let leftError = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously left |> ignore)
        let rightError = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously right |> ignore)
        Assert.Equal("and! failure", leftError.Message)
        Assert.Equal("and! failure", rightError.Message)

    [<Fact>]
    let ``and! gives both Async2 computations a token linked to the start token`` () =
        use cts = new CancellationTokenSource()
        let computation = async2 {
            let! a = async2 {
                let! ct = CurrentCancellationToken
                return ct
            }
            and! b = async2 {
                do! Task.Yield()
                let! ct = CurrentCancellationToken
                return ct
            }
            return a, b
        }
        let a, b = Async2.RunSynchronously(computation, cancellationToken = cts.Token)
        // Both operands run in the same scope, as the computations of Async.Parallel do.
        Assert.Equal(a, b)
        Assert.NotEqual(cts.Token, a)

    [<Fact>]
    let ``and! cancels both operands when the start is cancelled`` () =
        use cts = new CancellationTokenSource()
        let cancelled = Collections.Concurrent.ConcurrentQueue<string>()
        let waitForCancel name = async2 {
            let! ct = CurrentCancellationToken
            try
                do! Task.Delay(TimeSpan.FromSeconds 10.0, ct)
            finally
                if ct.IsCancellationRequested then cancelled.Enqueue name
            return 0
        }
        let computation = async2 {
            let! a = waitForCancel "a"
            and! b = waitForCancel "b"
            return a + b
        }
        // Both operands wait in their delay when the start returns.
        let task = Async2.StartImmediateAsTask(computation, cancellationToken = cts.Token)
        cts.Cancel()
        Assert.ThrowsAny<OperationCanceledException>(fun () -> task.GetAwaiter().GetResult() |> ignore) |> ignore
        Assert.Equal<string list>([ "a"; "b" ], cancelled |> Seq.sort |> List.ofSeq)

    [<Fact>]
    let ``and! cancels the right operand when the left operand fails`` () =
        let rightCancelled = ref false
        // The left operand fails only after the right operand started. Otherwise the right operand does not start.
        let rightStarted = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let computation = async2 {
            let! a = async2 {
                do! rightStarted.Task
                return invalidOp "left"
            }
            and! b = async2 {
                let! ct = CurrentCancellationToken
                rightStarted.SetResult()
                try
                    do! Task.Delay(TimeSpan.FromSeconds 10.0, ct)
                finally
                    rightCancelled.Value <- ct.IsCancellationRequested
                return 2
            }
            return a + b
        }
        // The right operand fails with its cancellation, but the left failure came first.
        let error = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously computation |> ignore)
        Assert.Equal("left", error.Message)
        Assert.True(rightCancelled.Value)

    [<Fact>]
    let ``and! cancels the left operand and waits for it when the right operand fails`` () =
        let leftCancelled = ref false
        let computation = async2 {
            let! a = async2 {
                let! ct = CurrentCancellationToken
                try
                    do! Task.Delay(TimeSpan.FromSeconds 10.0, ct)
                finally
                    leftCancelled.Value <- ct.IsCancellationRequested
                return 1
            }
            and! b = async2 {
                do! Task.Yield()
                return invalidOp "right"
            }
            return a + b
        }
        let error = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously computation |> ignore)
        Assert.Equal("right", error.Message)
        // The finally of the left operand ran before the and! failed.
        Assert.True(leftCancelled.Value)

    [<Fact>]
    let ``and! does not start the right operand when the left operand fails before it suspends`` () =
        let rightStarted = ref false
        let computation = async2 {
            let! a = async2 { return invalidOp "left" }
            and! b = async2 {
                rightStarted.Value <- true
                return 2
            }
            return a + b
        }
        let error = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously computation |> ignore)
        Assert.Equal("left", error.Message)
        Assert.False(rightStarted.Value)

    [<Fact>]
    let ``and! waits for a hot right operand when the left operand fails before it suspends`` () =
        let right = Task.Delay(200).ContinueWith(fun (_: Task) -> 2)
        let computation = async2 {
            let! a = async2 { return invalidOp "left" }
            and! b = right
            return a + b
        }
        let error = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously computation |> ignore)
        Assert.Equal("left", error.Message)
        Assert.True right.IsCompleted

    /// Waits with a cancellation callback that throws, and completes `started` when the callback is registered.
    let private waitWithThrowingCallback (started: TaskCompletionSource) (finished: bool ref) = async2 {
        let! ct = CurrentCancellationToken
        use _ = ct.Register(fun () -> invalidOp "callback")
        started.SetResult()
        try
            do! Task.Delay(TimeSpan.FromSeconds 10.0, ct)
        finally
            finished.Value <- true
        return 1
    }

    [<Fact>]
    let ``and! rethrows the left failure when a cancellation callback of the right operand throws`` () =
        let started = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let finished = ref false
        let computation = async2 {
            let! a = async2 {
                do! started.Task
                return invalidOp "left"
            }
            and! b = waitWithThrowingCallback started finished
            return a + b
        }
        let error = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously computation |> ignore)
        Assert.Equal("left", error.Message)
        Assert.True finished.Value

    [<Fact>]
    let ``and! rethrows the right failure when a cancellation callback of the left operand throws`` () =
        let started = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let finished = ref false
        let computation = async2 {
            let! a = waitWithThrowingCallback started finished
            and! b = async2 {
                do! started.Task
                return invalidOp "right"
            }
            return a + b
        }
        let error = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously computation |> ignore)
        Assert.Equal("right", error.Message)
        Assert.True finished.Value

    let rec private leftNested leaf depth : Async2<int> = async2 {
        if depth = 0 then
            return! leaf
        else
            let! a = leftNested leaf (depth - 1)
            and! b = async2 { return 1 }
            return a + b
    }

    let rec private rightNested leaf depth : Async2<int> = async2 {
        if depth = 0 then
            return! leaf
        else
            let! a = async2 { return 1 }
            and! b = rightNested leaf (depth - 1)
            return a + b
    }

    [<Theory>]
    [<InlineData(true)>]
    [<InlineData(false)>]
    let ``Deep recursion through an operand of and! does not overflow the stack`` (left: bool) =
        let nested = if left then leftNested else rightNested
        Assert.Equal(100_000, Async2.RunSynchronously(nested (async2 { return 0 }) 100_000))

    [<Fact>]
    let ``Cancellation of deeply nested and! does not overflow the stack`` () =
        use cts = new CancellationTokenSource()
        let reached = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let leaf = async2 {
            let! ct = CurrentCancellationToken
            reached.SetResult()
            do! Task.Delay(Timeout.Infinite, ct)
            return 0
        }
        // The start has room for the nested operands. The thread that cancels has a small stack.
        let task = Async2.StartAsTask(leftNested leaf 2_000, cancellationToken = cts.Token)
        reached.Task.Wait()
        let canceller = Thread((fun () -> cts.Cancel()), 256 * 1024)
        canceller.Start()
        canceller.Join()
        Assert.ThrowsAny<OperationCanceledException>(fun () -> task.GetAwaiter().GetResult() |> ignore) |> ignore

    [<System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)>]
    let private throwInNamedFrame () : int = invalidOp "body"

    /// The compiler lost this trace before the fix of dotnet/fsharp#20869.
    [<Fact>]
    let ``A failure keeps its stack trace through use of a resource whose DisposeAsync suspends`` () =
        let resource =
            { new IAsyncDisposable with
                member _.DisposeAsync() = ValueTask(Task.Delay 1) }
        let computation = async2 {
            use _ = resource
            return throwInNamedFrame ()
        }
        let error = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously computation |> ignore)
        Assert.Contains(nameof throwInNamedFrame, error.StackTrace)

    /// A builder member without the attribute lets a consumer compile without runtime async and get wrong values
    /// (dotnet/fsharp#21001).
    [<Fact>]
    let ``Every builder member has NoDynamicInvocation`` () =
        let isBuilder (t: Type) = t = typeof<Async2Builder> || (t.Name.StartsWith "Async2Builder" && t.Name.EndsWith "Extensions")
        let members =
            typeof<Async2Builder>.Assembly.GetTypes()
            |> Array.filter isBuilder
            |> Array.collect (fun t ->
                t.GetMethods(
                    Reflection.BindingFlags.Public
                    ||| Reflection.BindingFlags.Instance
                    ||| Reflection.BindingFlags.Static
                    ||| Reflection.BindingFlags.DeclaredOnly
                ))
        Assert.True(members.Length > 30, $"Found only {members.Length} members")
        Assert.Empty(
            members
            |> Array.filter (fun m -> isNull (Attribute.GetCustomAttribute(m, typeof<NoDynamicInvocationAttribute>)))
            |> Array.map (fun m -> $"{m.DeclaringType.Name}.{m.Name}")
        )

    [<Fact>]
    let ``and! rethrows the first failure of three operands`` () =
        let computation = async2 {
            let! a = async2 {
                let! ct = CurrentCancellationToken
                do! Task.Delay(TimeSpan.FromSeconds 10.0, ct)
                return 1
            }
            and! b = async2 {
                let! ct = CurrentCancellationToken
                do! Task.Delay(TimeSpan.FromSeconds 10.0, ct)
                return 2
            }
            and! c = async2 {
                do! Task.Yield()
                return invalidOp "third"
            }
            return a + b + c
        }
        let error = Assert.Throws<InvalidOperationException>(fun () -> Async2.RunSynchronously computation |> ignore)
        Assert.Equal("third", error.Message)

    [<Fact>]
    let ``Tail call chains completed on another thread while the caller starts to wait`` () =
        // The last frame of each chain completes on the thread pool, so the completion races with the caller
        // that registers its continuation on the chain.
        let leaf (i: int) = async2 {
            do! Task.Run(fun () -> Thread.SpinWait 20)
            return i
        }
        let head (i: int) = async2 { return! leaf i }
        let computation = async2 {
            let mutable total = 0L
            for i in 1 .. 20_000 do
                let! x = head i
                total <- total + int64 x
            return total
        }
        Assert.Equal(200_010_000L, Async2.RunSynchronously computation)
