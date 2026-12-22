namespace Microsoft.FSharp.Control

open System
open System.Runtime.CompilerServices
open System.Threading
open System.Threading.Channels
open System.Threading.Tasks
open Microsoft.FSharp.Control.AsyncSeq2Implementation

[<AutoOpen>]
module AsyncSeq2ConcurrentOperations =
    /// Counts the running jobs of `mapParallel`. The producer holds one count while it starts jobs. Thus
    /// `AllFinished` completes only after the producer stops and every job finishes.
    [<Sealed>]
    type private RunningJobs() =
        let allFinished = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let mutable count = 1

        member _.Start() = Interlocked.Increment(&count) |> ignore

        member _.Finish() =
            if Interlocked.Decrement(&count) = 0 then
                allFinished.SetResult()

        member _.AllFinished = allFinished.Task

    let private mapParallel unordered parallelism (mapping: 'T -> Async2<'U>) (source: AsyncSeq2<'T>) : AsyncSeq2<'U> =
        AsyncSeq2Internal.checkNonNull (nameof source) source
        if parallelism < 1 then invalidArg (nameof parallelism) "Parallelism must be positive."
        asyncSeq2 {
            let! ct = CurrentCancellationToken
            use linked = CancellationTokenSource.CreateLinkedTokenSource(ct)
            use throttle = new SemaphoreSlim(parallelism)
            let token = linked.Token
            let ordered = Channel.CreateUnbounded<Task<'U>>()
            let unorderedResults = Channel.CreateUnbounded<'U>()

            let producer = runtimeTask {
                let jobs = RunningJobs()
                try
                    use enumerator = source.GetAsyncEnumerator(token)
                    let mutable running = true
                    while running do
                        let! next = enumerator.MoveNextAsync()
                        if next then
                            do! throttle.WaitAsync(token)
                            let current = enumerator.Current
                            jobs.Start()
                            let work = runtimeTask {
                                try
                                    try
                                        let! result = Async2.StartAsTask(mapping current, cancellationToken = token)
                                        if unordered then
                                            do! unorderedResults.Writer.WriteAsync(result, token)
                                        return result
                                    with error when unordered ->
                                        // Nothing reads the task of an unordered job, so the failure goes to the channel.
                                        if not token.IsCancellationRequested then
                                            unorderedResults.Writer.TryComplete(error) |> ignore
                                        return Unchecked.defaultof<'U>
                                finally
                                    throttle.Release() |> ignore
                                    jobs.Finish()
                            }
                            if not unordered then
                                do! ordered.Writer.WriteAsync(work, token)
                        else
                            running <- false
                with
                | :? OperationCanceledException when token.IsCancellationRequested -> ()
                | error ->
                    ordered.Writer.TryComplete(error) |> ignore
                    unorderedResults.Writer.TryComplete(error) |> ignore

                // Also when the consumer stops early or the source fails: no job runs after the sequence ends, and
                // unordered results are complete before the channel closes.
                jobs.Finish()
                do! jobs.AllFinished
                ordered.Writer.TryComplete() |> ignore
                unorderedResults.Writer.TryComplete() |> ignore
            }

            try
                if unordered then
                    for result in unorderedResults.Reader.ReadAllAsync(ct) do
                        yield result
                else
                    for work in ordered.Reader.ReadAllAsync(ct) do
                        let! result = work
                        yield result
            finally
                linked.Cancel()
                AsyncHelpers.Await(producer)
        }

    /// Writes the items of `source` to `channel`. A failure closes the channel.
    let private produceInto (channel: ChannelWriter<'V>) (wrap: 'T -> 'V) (token: CancellationToken) (source: AsyncSeq2<'T>) : Task<unit> =
        runtimeTask {
            // Producers start synchronously, so nested merges would recurse one level per source. Move to the thread
            // pool when the stack runs low.
            if not (RuntimeHelpers.TryEnsureSufficientExecutionStack()) then
                do! Task.Yield()

            try
                use enumerator = source.GetAsyncEnumerator(token)
                let mutable running = true

                while running do
                    let! next = enumerator.MoveNextAsync()

                    if next then
                        do! channel.WriteAsync(wrap enumerator.Current, token)
                    else
                        running <- false
            with
            | :? OperationCanceledException when token.IsCancellationRequested -> ()
            | error -> channel.TryComplete(error) |> ignore
        }

    /// Yields the items of all producers in the order in which they arrive. All producers write to one channel, so the
    /// cost of an item does not depend on their number.
    let private mergeProducers (startProducers: ChannelWriter<'V> -> CancellationToken -> Task<unit> array) : AsyncSeq2<'V> =
        asyncSeq2 {
            let! ct = CurrentCancellationToken
            use linked = CancellationTokenSource.CreateLinkedTokenSource(ct)
            let channel = Channel.CreateUnbounded<'V>(UnboundedChannelOptions(SingleReader = true))
            let completed = Task.WhenAll(startProducers channel.Writer linked.Token)

            completed.ContinueWith((fun (_: Task) -> channel.Writer.TryComplete() |> ignore), TaskScheduler.Default)
            |> ignore

            try
                for value in channel.Reader.ReadAllAsync(ct) do
                    yield value
            finally
                linked.Cancel()
                AsyncHelpers.Await(completed) |> ignore
        }

    type AsyncSeq2 with
        static member mapAsyncParallel(mapping: 'T -> Async2<'U>) (source: AsyncSeq2<'T>) : AsyncSeq2<'U> =
            mapParallel false Int32.MaxValue mapping source

        static member mapAsyncParallelThrottled(parallelism: int) (mapping: 'T -> Async2<'U>) (source: AsyncSeq2<'T>) : AsyncSeq2<'U> =
            mapParallel false parallelism mapping source

        static member mapAsyncUnorderedParallel(mapping: 'T -> Async2<'U>) (source: AsyncSeq2<'T>) : AsyncSeq2<'U> =
            mapParallel true Int32.MaxValue mapping source

        static member mapAsyncUnorderedParallelThrottled(parallelism: int) (mapping: 'T -> Async2<'U>) (source: AsyncSeq2<'T>) : AsyncSeq2<'U> =
            mapParallel true parallelism mapping source

        static member iterAsyncParallel(action: 'T -> Async2<unit>) (source: AsyncSeq2<'T>) : Async2<unit> =
            AsyncSeq2.mapAsyncParallel action source |> AsyncSeq2.iter ignore

        static member iterAsyncParallelThrottled(parallelism: int) (action: 'T -> Async2<unit>) (source: AsyncSeq2<'T>) : Async2<unit> =
            AsyncSeq2.mapAsyncParallelThrottled parallelism action source |> AsyncSeq2.iter ignore

        static member takeUntilSignal(signal: Async2<unit>) (source: AsyncSeq2<'T>) : AsyncSeq2<'T> =
            AsyncSeq2Internal.checkNonNull (nameof source) source
            asyncSeq2 {
                let! ct = CurrentCancellationToken
                use linked = CancellationTokenSource.CreateLinkedTokenSource(ct)
                use enumerator = source.GetAsyncEnumerator(linked.Token)
                let stopped = Async2.StartAsTask(signal, cancellationToken = linked.Token)
                try
                    let mutable running = true
                    while running do
                        let next = enumerator.MoveNextAsync().AsTask()
                        let! winner = Task.WhenAny(next :> Task, stopped :> Task)
                        if obj.ReferenceEquals(winner, stopped) then
                            do! stopped
                            linked.Cancel()
                            let! nextError =
                                next.ContinueWith(
                                    (fun (task: Task<bool>) ->
                                        if task.IsFaulted then Some task.Exception.InnerException
                                        elif task.IsCanceled then Some (OperationCanceledException(linked.Token) :> exn)
                                        else None),
                                    TaskScheduler.Default)
                            match nextError with
                            | Some (:? OperationCanceledException) when linked.IsCancellationRequested -> ()
                            | Some error -> AsyncSeq2Internal.rethrow error
                            | None -> ()
                            running <- false
                        else
                            let! hasValue = next
                            if hasValue then yield enumerator.Current
                            else running <- false
                finally
                    linked.Cancel()
            }

        static member takeUntil(signal: Async2<unit>) (source: AsyncSeq2<'T>) : AsyncSeq2<'T> =
            AsyncSeq2.takeUntilSignal signal source

        static member skipUntilSignal(signal: Async2<unit>) (source: AsyncSeq2<'T>) : AsyncSeq2<'T> =
            AsyncSeq2Internal.checkNonNull (nameof source) source
            asyncSeq2 {
                let! ct = CurrentCancellationToken
                use linked = CancellationTokenSource.CreateLinkedTokenSource(ct)
                let started = Async2.StartAsTask(signal, cancellationToken = linked.Token)
                try
                    for value in source do
                        if started.IsCompleted then
                            do! started
                            yield value
                finally
                    linked.Cancel()
            }

        static member skipUntil(signal: Async2<unit>) (source: AsyncSeq2<'T>) : AsyncSeq2<'T> =
            AsyncSeq2.skipUntilSignal signal source

        static member mergeChoice(first: AsyncSeq2<'T>) (second: AsyncSeq2<'U>) : AsyncSeq2<Choice<'T, 'U>> =
            AsyncSeq2Internal.checkNonNull (nameof first) first
            AsyncSeq2Internal.checkNonNull (nameof second) second
            mergeProducers (fun channel token ->
                [|
                    produceInto channel Choice1Of2 token first
                    produceInto channel Choice2Of2 token second
                |])

        static member merge(first: AsyncSeq2<'T>) (second: AsyncSeq2<'T>) : AsyncSeq2<'T> =
            AsyncSeq2Internal.checkNonNull (nameof first) first
            AsyncSeq2Internal.checkNonNull (nameof second) second
            AsyncSeq2.mergeAll [ first; second ]

        static member mergeAll(sources: seq<AsyncSeq2<'T>>) : AsyncSeq2<'T> =
            AsyncSeq2Internal.checkNonNull (nameof sources) sources
            AsyncSeq2.delay (fun () ->
                let sources = Seq.toArray sources

                for source in sources do
                    AsyncSeq2Internal.checkNonNull (nameof sources) source

                mergeProducers (fun channel token -> sources |> Array.map (produceInto channel id token)))

        static member combineLatestWithAsync(combine: 'T -> 'U -> Async2<'V>) (first: AsyncSeq2<'T>) (second: AsyncSeq2<'U>) : AsyncSeq2<'V> =
            AsyncSeq2Internal.checkNonNull (nameof first) first
            AsyncSeq2Internal.checkNonNull (nameof second) second
            asyncSeq2 {
                let mutable left = ValueNone
                let mutable right = ValueNone
                for next in AsyncSeq2.mergeChoice first second do
                    match next with
                    | Choice1Of2 value -> left <- ValueSome value
                    | Choice2Of2 value -> right <- ValueSome value
                    match left, right with
                    | ValueSome a, ValueSome b ->
                        let! result = combine a b
                        yield result
                    | _ -> ()
            }

        static member combineLatestWith(combine: 'T -> 'U -> 'V) (first: AsyncSeq2<'T>) (second: AsyncSeq2<'U>) : AsyncSeq2<'V> =
            AsyncSeq2.combineLatestWithAsync (fun left right -> async2 { return combine left right }) first second

        static member combineLatest(first: AsyncSeq2<'T>) (second: AsyncSeq2<'U>) : AsyncSeq2<'T * 'U> =
            AsyncSeq2.combineLatestWith (fun left right -> left, right) first second

        static member bufferByCountAndTime(bufferSize: int) (timeoutMs: int) (source: AsyncSeq2<'T>) : AsyncSeq2<'T[]> =
            if bufferSize < 1 then invalidArg (nameof bufferSize) "Buffer size must be positive."
            if timeoutMs < 1 then invalidArg (nameof timeoutMs) "Timeout must be positive."
            AsyncSeq2Internal.checkNonNull (nameof source) source
            asyncSeq2 {
                let completed = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
                let values = asyncSeq2 {
                    yield! source
                    completed.TrySetResult(()) |> ignore
                }
                let ticks =
                    AsyncSeq2.intervalMs timeoutMs
                    |> AsyncSeq2.skip 1
                    |> AsyncSeq2.takeUntilSignal (async2 { do! completed.Task })
                let buffer = ResizeArray<'T>()
                for next in AsyncSeq2.mergeChoice values ticks do
                    match next with
                    | Choice1Of2 value ->
                        buffer.Add value
                        if buffer.Count = bufferSize then
                            yield buffer.ToArray()
                            buffer.Clear()
                    | Choice2Of2 _ ->
                        if buffer.Count > 0 then
                            yield buffer.ToArray()
                            buffer.Clear()
                if buffer.Count > 0 then yield buffer.ToArray()
            }

        static member bufferByTime(timeoutMs: int) (source: AsyncSeq2<'T>) : AsyncSeq2<'T[]> =
            AsyncSeq2.bufferByCountAndTime Int32.MaxValue timeoutMs source

        /// Produces the next element while the consumer handles the current one. At most one element waits in
        /// the buffer, so a fast producer cannot run ahead of a slow consumer (AsyncSeq's prefetch is bounded too).
        static member prefetch(source: AsyncSeq2<'T>) : AsyncSeq2<'T> =
            AsyncSeq2Internal.checkNonNull (nameof source) source
            asyncSeq2 {
                let! ct = CurrentCancellationToken
                use linked = CancellationTokenSource.CreateLinkedTokenSource(ct)
                let token = linked.Token
                let channel = Channel.CreateBounded<'T>(BoundedChannelOptions(1, SingleReader = true, SingleWriter = true))

                let produce = runtimeTask {
                    try
                        use enumerator = source.GetAsyncEnumerator(token)
                        let mutable running = true
                        while running do
                            let! next = enumerator.MoveNextAsync()
                            if next then
                                do! channel.Writer.WriteAsync(enumerator.Current, token)
                            else
                                running <- false
                        channel.Writer.TryComplete() |> ignore
                    with
                    | :? OperationCanceledException when token.IsCancellationRequested -> channel.Writer.TryComplete() |> ignore
                    | error -> channel.Writer.TryComplete(error) |> ignore
                }

                try
                    for value in channel.Reader.ReadAllAsync(ct) do
                        yield value
                finally
                    linked.Cancel()
                    AsyncHelpers.Await(produce)
            }
