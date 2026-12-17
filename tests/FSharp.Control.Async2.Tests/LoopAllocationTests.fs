namespace FSharp.Control.Async2.Tests

open System
open System.Collections.Generic
open System.Threading.Tasks
open Xunit
open Microsoft.FSharp.Control

/// A loop in `async2` that does not suspend must not allocate on each iteration. If a closure of the builder stays in
/// the loop body, each iteration allocates it, and each `let mutable` that it captures becomes a ref cell.
module LoopAllocationTests =

    /// Each loop adds `count + ... + 1` to this value. A small result can come from the cache of completed tasks,
    /// and then the two runs of a test would not allocate the same task.
    [<Literal>]
    let private Start = 1_000_000

    let private expected count = Start + count * (count + 1) / 2

    type private Noop() =
        interface IDisposable with
            member _.Dispose() = ()

    let private noop = new Noop()

    let private whilePlain count =
        async2 {
            let mutable n = count
            let mutable sum = Start

            while n > 0 do
                sum <- sum + n
                n <- n - 1

            return sum
        }

    let private whileIfStatement (flag: bool) count =
        async2 {
            let mutable n = count
            let mutable sum = Start

            while n > 0 do
                if flag then
                    sum <- 0

                sum <- sum + n
                n <- n - 1

            return sum
        }

    let private whileIfAwait (flag: bool) count =
        async2 {
            let mutable n = count
            let mutable sum = Start

            while n > 0 do
                if flag then
                    do! Task.Yield()

                sum <- sum + n
                n <- n - 1

            return sum
        }

    let private whileIfElseLoop count =
        async2 {
            let mutable n = count
            let mutable sum = Start

            while n > 0 do
                if n % 2 = 0 then
                    let mutable k = n

                    while k > 0 do
                        sum <- sum + 1
                        k <- k - 1
                else
                    sum <- sum + n

                n <- n - 1

            return sum
        }

    let private whileBigGuard (never: int) count =
        async2 {
            let mutable n = count
            let mutable sum = Start

            while (n > 0 && sum <> never && sum + n <> never && (n % 7 <> never || sum % 5 <> never))
                  || (n > Int32.MaxValue - 1 && sum > never * never) do
                sum <- sum + n
                n <- n - 1

            return sum
        }

    let private whileTryFinally count =
        async2 {
            let mutable n = count
            let mutable sum = Start

            while n > 0 do
                try
                    sum <- sum + n
                finally
                    n <- n - 1

            return sum
        }

    let private whileTryWith count =
        async2 {
            let mutable n = count
            let mutable sum = Start

            while n > 0 do
                try
                    sum <- sum + n
                with _ ->
                    sum <- 0

                n <- n - 1

            return sum
        }

    let private whileUse count =
        async2 {
            let mutable n = count
            let mutable sum = Start

            while n > 0 do
                use _ = noop
                sum <- sum + n
                n <- n - 1

            return sum
        }

    let private whileBindToken count =
        async2 {
            let mutable n = count
            let mutable sum = Start

            while n > 0 do
                let! token = CurrentCancellationToken

                if not token.IsCancellationRequested then
                    sum <- sum + n

                n <- n - 1

            return sum
        }

    let private whileCompletedAwaits count =
        async2 {
            let mutable n = count
            let mutable sum = Start

            while n > 0 do
                do! Task.CompletedTask
                let! x = ValueTask<int>(n)
                sum <- sum + x
                n <- n - 1

            return sum
        }

    let private forRange count =
        async2 {
            let mutable sum = Start

            for i in 1..count do
                sum <- sum + i

            return sum
        }

    let private forRangeIfAwait (flag: bool) count =
        async2 {
            let mutable sum = Start

            for i in 1..count do
                if flag then
                    do! Task.Yield()

                sum <- sum + i

            return sum
        }

    let private forItems (items: seq<int>) =
        async2 {
            let mutable sum = Start

            for i in items do
                sum <- sum + i

            return sum
        }

    /// Makes the computation of a case for `count` iterations. The input of a loop over items is made here, outside
    /// the measured run.
    let private prepare name count : unit -> Async2<int> =
        match name with
        | "while" -> fun () -> whilePlain count
        | "while, if without await" -> fun () -> whileIfStatement false count
        | "while, if with an await that does not run" -> fun () -> whileIfAwait false count
        | "while, if/else with a loop in a branch" -> fun () -> whileIfElseLoop count
        | "while, large guard" -> fun () -> whileBigGuard -1 count
        | "while, try/finally" -> fun () -> whileTryFinally count
        | "while, try/with" -> fun () -> whileTryWith count
        | "while, use" -> fun () -> whileUse count
        | "while, let! that does not await" -> fun () -> whileBindToken count
        | "while, awaits of completed tasks" -> fun () -> whileCompletedAwaits count
        | "for over a range" -> fun () -> forRange count
        | "for over a range, if with an await that does not run" -> fun () -> forRangeIfAwait false count
        | "for over an array" ->
            let items = [| 1..count |]
            fun () -> forItems items
        | "for over a list" ->
            let items = [ 1..count ]
            fun () -> forItems items
        | "for over a seq" ->
            let items = List<int>(seq { 1..count }) :> seq<int>
            fun () -> forItems items
        | _ -> invalidArg (nameof name) $"Unknown case {name}."

    /// The bytes that this thread allocates to start and complete one run. A first run before the measured run
    /// compiles the code and fills the caches.
    let private allocatedBytes (run: unit -> Async2<int>) count =
        Assert.Equal(expected count, Async2.StartImmediateAsTask(run ()).Result)
        let before = GC.GetAllocatedBytesForCurrentThread()
        let task = Async2.StartImmediateAsTask(run ())
        let allocated = GC.GetAllocatedBytesForCurrentThread() - before
        Assert.True(task.IsCompletedSuccessfully, "The loop must complete without a suspension.")
        Assert.Equal(expected count, task.Result)
        allocated

    [<Theory>]
    [<InlineData("while")>]
    [<InlineData("while, if without await")>]
    [<InlineData("while, if with an await that does not run")>]
    [<InlineData("while, if/else with a loop in a branch")>]
    [<InlineData("while, large guard")>]
    [<InlineData("while, try/finally")>]
    [<InlineData("while, try/with")>]
    [<InlineData("while, use")>]
    [<InlineData("while, let! that does not await")>]
    [<InlineData("while, awaits of completed tasks")>]
    [<InlineData("for over a range")>]
    [<InlineData("for over a range, if with an await that does not run")>]
    [<InlineData("for over an array")>]
    [<InlineData("for over a list")>]
    [<InlineData("for over a seq")>]
    let ``A loop that does not suspend allocates nothing on each iteration`` (name: string) =
#if DEBUG
        // Without optimization, the compiler keeps the binding of `first` in `Combine`. Then the code of the `if`
        // stays a closure, and the branch that has a loop allocates it.
        if name = "while, if/else with a loop in a branch" then
            Assert.Skip "Only optimized code applies the branches of an if directly."
#endif
        let few = allocatedBytes (prepare name 16) 16
        let many = allocatedBytes (prepare name 1016) 1016
        Assert.Equal(few, many)
