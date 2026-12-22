namespace Microsoft.FSharp.Control.AsyncSeq2Implementation

open System
open System.Collections.Generic
open System.Runtime.CompilerServices
open System.Runtime.ExceptionServices
open System.Threading
open System.Threading.Tasks
open Microsoft.FSharp.Control
open Microsoft.FSharp.Core.CompilerServices.StateMachineHelpers

#nowarn "57"
#nowarn "1204"

/// Enumerates `source` and passes each item through a synchronous function that yields a value or skips the item.
///
/// It behaves as `asyncSeq2 { for item in source do ... }` does: it opens the source at the first step, and closes it
/// before the step that ends the sequence or fails completes. But a step whose item is ready does not enter an async
/// method, which costs more than most functions. See `EarlyStep`.
[<Sealed>]
type internal DirectEnumerator<'T, 'U>
    (source: IAsyncEnumerable<'T>, createChooser: unit -> ('T -> 'U voption), token: CancellationToken) =

    let mutable state = AsyncSeq2State.Idle
    let mutable inner = Unchecked.defaultof<IAsyncEnumerator<'T>>
    let mutable chooser = Unchecked.defaultof<'T -> 'U voption>
    let mutable current = Unchecked.defaultof<'U>
    let mutable early = EarlyStep()

    /// Opens the source at the first step.
    let openSource () =
        if isNull (box inner) then
            chooser <- createChooser ()
            inner <- source.GetAsyncEnumerator token

    /// Runs until an item yields a value or the sequence ends.
    member private _.MoveNextCore() : ValueTask<bool> =
        __runtimeAsyncReturnValueTask (
            let mutable running = true
            let mutable produced = false
            let mutable failure: ExceptionDispatchInfo | null = null

            try
                // A kept step comes from an open source, or is the failure to open it.
                if not early.IsStarted then
                    openSource ()

                while running do
                    // Two awaits, for the reason given in `AsyncSeq2Enumerator`.
                    let hasNext =
                        if early.IsStarted then
                            AsyncHelpers.Await(early.Take())
                        else
                            AsyncHelpers.Await(inner.MoveNextAsync())

                    if hasNext then
                        match chooser inner.Current with
                        | ValueSome value ->
                            current <- value
                            produced <- true
                            running <- false
                        | ValueNone -> ()
                    else
                        running <- false
            with error ->
                failure <- ExceptionDispatchInfo.Capture error

            if produced then
                state <- AsyncSeq2State.Idle
            else
                state <- AsyncSeq2State.Done
                current <- Unchecked.defaultof<'U>

                // The source is not open when it failed to open.
                if not (isNull (box inner)) then
                    AsyncHelpers.Await(inner.DisposeAsync())

                match failure with
                | null -> ()
                | failure -> failure.Throw()

            produced
        )

    /// Runs until an item yields a value. False if a step suspends, fails or ends the sequence. That step is kept.
    member private _.TryMoveNext() : bool =
        let flow = FlowState.Capture()
        let mutable running = true
        let mutable produced = false

        try
            openSource ()

            while running do
                let step = inner.MoveNextAsync()

                if not step.IsCompletedSuccessfully then
                    early.Keep step
                    running <- false
                else
                    early.Completed()

                    // The result can be read only once from some sources.
                    if step.Result then
                        match chooser inner.Current with
                        | ValueSome value ->
                            current <- value
                            produced <- true
                            running <- false
                        | ValueNone -> ()
                    else
                        early.Keep(ValueTask<bool> false)
                        running <- false
        with error ->
            early.Keep(ValueTask.FromException<bool> error)

        flow.Restore()
        produced

    interface IAsyncEnumerator<'U> with
        member _.Current = current

        member this.MoveNextAsync() =
            match state with
            | AsyncSeq2State.Idle ->
                state <- AsyncSeq2State.Moving

                if not (early.Skip()) && this.TryMoveNext() then
                    state <- AsyncSeq2State.Idle
                    ValueTask<bool> true
                else
                    this.MoveNextCore()
            | AsyncSeq2State.Done -> ValueTask<bool> false
            | _ -> invalidOp "Concurrent MoveNextAsync calls are not supported."

        member _.DisposeAsync() =
            match state with
            | AsyncSeq2State.Idle ->
                state <- AsyncSeq2State.Done

                if isNull (box inner) then
                    ValueTask()
                else
                    inner.DisposeAsync()
            | AsyncSeq2State.Moving -> invalidOp "DisposeAsync cannot be called while MoveNextAsync is pending."
            | _ -> ValueTask()

/// Operators that pass each item through a synchronous function. See `DirectEnumerator`.
module internal AsyncSeq2Direct =

    /// `createChooser` runs once for each enumeration, so the function that it returns can keep state.
    let chooseWith (createChooser: unit -> ('T -> 'U voption)) (source: IAsyncEnumerable<'T>) : IAsyncEnumerable<'U> =
        { new IAsyncEnumerable<'U> with
            member _.GetAsyncEnumerator token =
                new DirectEnumerator<'T, 'U>(source, createChooser, token) }

    let choose (chooser: 'T -> 'U voption) source =
        chooseWith (fun () -> chooser) source

    let map (mapping: 'T -> 'U) source =
        choose (fun item -> ValueSome(mapping item)) source

    let filter (predicate: 'T -> bool) source =
        choose (fun item -> if predicate item then ValueSome item else ValueNone) source
