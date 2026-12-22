namespace Microsoft.FSharp.Control.AsyncSeq2Implementation

open System
open System.Collections.Generic
open System.Runtime.CompilerServices
open System.Threading
open System.Threading.Tasks

open Microsoft.FSharp.Control
open Microsoft.FSharp.Control.AwaitableHelpers
open Microsoft.FSharp.Core.CompilerServices

module RuntimeAsyncBuilderHelpers =

    // A delegate to unify dissimilar builder source types, this allows us to have no additional Bind or MergeSources overloads.
    // The delegate's invocation is inlined, so this is zero cost.
    type Started<'T> = delegate of unit -> 'T

    let inline startAwaitable awaitable =
        // Make sure the delegate captures only started awaitables to make MergeSources concurrent.
        let awaiter = Awaitable.getAwaiter awaitable
        Started(fun () -> Awaiter.await awaiter)

open RuntimeAsyncBuilderHelpers

// Each builder member is `NoDynamicInvocation`, for the reason given at `Async2Builder`.
type RuntimeAsyncBuilder() =

    [<NoDynamicInvocation>]
    member inline _.Delay([<InlineIfLambda>] generator: unit -> 'T) = generator

    [<NoDynamicInvocation>]
    member inline _.Zero() = ()
    [<NoDynamicInvocation>]
    member inline _.Return(value: 'T) = value

    [<NoDynamicInvocation>]
    member inline _.Combine(first: unit, [<InlineIfLambda>] second) =
        ignore first
        second()

    [<NoDynamicInvocation>]
    member inline _.Combine(first, [<InlineIfLambda>] second) =
        first()
        second()

    [<NoDynamicInvocation>]
    member inline _.TryWith([<InlineIfLambda>] body, [<InlineIfLambda>] handler) =
        try body() with error -> handler error

    [<NoDynamicInvocation>]
    member inline _.TryFinally([<InlineIfLambda>] body, [<InlineIfLambda>] compensation) =
        try body() finally compensation()

    [<NoDynamicInvocation>]
    member inline _.Using(resource, [<InlineIfLambda>] body) =
        try
            body resource
        finally
            match box resource with
            | :? IAsyncDisposable as disposable -> AsyncHelpers.Await(disposable.DisposeAsync())
            | :? IDisposable as disposable -> disposable.Dispose()
            | _ -> ()

    [<NoDynamicInvocation>]
    member inline _.While(guard, [<InlineIfLambda>] body) =
        while guard() do body()

    [<NoDynamicInvocation>]
    member inline _.For(sequence, [<InlineIfLambda>] body) =
        for item in sequence do body item

    [<NoDynamicInvocation>]
    member inline this.For(sequence: IAsyncEnumerable<'T>, [<InlineIfLambda>] body) =
        this.Using(sequence.GetAsyncEnumerator(), fun enumerator ->
            while enumerator.MoveNextAsync() |> AsyncHelpers.Await do
                body enumerator.Current)

    [<NoDynamicInvocation>]
    member inline _.Bind([<InlineIfLambda>] await: Started<'T>, [<InlineIfLambda>] continuation) =
        await.Invoke() |> continuation

    [<NoDynamicInvocation>]
    member inline _.ReturnFrom([<InlineIfLambda>]  await: Started<'T>) =
        await.Invoke()

    [<NoDynamicInvocation>]
    member inline _.MergeSources([<InlineIfLambda>] left: Started<'A>, [<InlineIfLambda>] right: Started<'B>) =
        Started(fun () ->
            let left = left.Invoke()
            let right = right.Invoke()
            struct (left, right))

[<AutoOpen>]
module RuntimeAsyncBuilderAwaitableExtensionsLowPriority =
    type RuntimeAsyncBuilder with
        // sources consumed by For method
        [<NoDynamicInvocation>]
        member inline _.Source(sequence: 'T seq) = sequence
        [<NoDynamicInvocation>]
        member inline _.Source(sequence: IAsyncEnumerable<'T>) = sequence

[<AutoOpen>]
module RuntimeAsyncBuilderAwaitableExtensionsMediumPriority =
    type RuntimeAsyncBuilder with
        // Bind also hot-start async computations
        // Bind tasklike awaitables not matching any of the above source types, with lower priority. 
        [<NoDynamicInvocation>]
        member inline _.Source(awaitable) = startAwaitable awaitable

[<AutoOpen>]
module RuntimeAsyncBuilderAwaitableExtensionsHighPriority =
    type RuntimeAsyncBuilder with
        // Canonical runtime async sources
        [<NoDynamicInvocation>]
        member inline _.Source(task: Task<'T>) = Started(fun () -> task |> AsyncHelpers.Await)
        [<NoDynamicInvocation>]
        member inline _.Source(task: Task) = Started(fun () -> task |> AsyncHelpers.Await)
        [<NoDynamicInvocation>]
        member inline _.Source(task: ValueTask<'T>) = Started(fun () -> task |> AsyncHelpers.Await)
        [<NoDynamicInvocation>]
        member inline _.Source(task: ValueTask) = Started(fun () -> task |> AsyncHelpers.Await)
        // Bind also cold-start Async2 computations
        [<NoDynamicInvocation>]
        member inline _.Source(computation: Async2<'T>) =
            Started(fun () -> Async2BuilderHelpers.awaitAsStart (Async2BuilderSources.SourceContext.OfToken CancellationToken.None) computation)

[<AutoOpen>]
module RuntimeTask =

    type RuntimeTaskBuilder() =
        inherit RuntimeAsyncBuilder()
        [<NoDynamicInvocation>]
        member inline _.Run([<InlineIfLambda>] code) : Task<'T> =
            __runtimeAsyncReturn(code())

    let runtimeTask = RuntimeTaskBuilder()

    type BackgroundRuntimeTaskBuilder() =
        inherit RuntimeAsyncBuilder()
        [<NoDynamicInvocation>]
        member inline _.Run([<InlineIfLambda>] code: unit -> 'T) : Task<'T> =
            if hasNoContext () then
                __runtimeAsyncReturn(code())
            else
            Task.Run<'T>(fun () -> __runtimeAsyncReturn (code()))

    let backgroundRuntimeTask = BackgroundRuntimeTaskBuilder()

    type ValueTaskBuilder () =
        inherit RuntimeAsyncBuilder()
        [<NoDynamicInvocation>]
        member inline _.Run([<InlineIfLambda>] code) : ValueTask<'T> =
            __runtimeAsyncReturnValueTask(code())

    let runtimeValueTask = ValueTaskBuilder()

    type ValueTaskUnitBuilder () =
        inherit RuntimeAsyncBuilder()
        [<NoDynamicInvocation>]
        member inline _.Run([<InlineIfLambda>] code) : ValueTask =
            __runtimeAsyncReturnValueTaskUnit(code())

    let runtimeValueTaskUnit = ValueTaskUnitBuilder()
