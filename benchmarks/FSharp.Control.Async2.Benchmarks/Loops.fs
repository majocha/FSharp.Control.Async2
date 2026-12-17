namespace FSharp.Control.Async2.Benchmarks

open System.Threading.Tasks
open BenchmarkDotNet.Attributes
open Microsoft.FSharp.Control

/// Loops in `async2` that do not suspend. A loop must not allocate on each iteration, so the allocation of a
/// benchmark does not change with `Count`. Tail recursion is the comparison: each step is a new frame.
[<MemoryDiagnoser>]
type LoopBenchmarks() =
    // A field, so the compiler cannot remove the branch that awaits.
    let mutable yieldEachStep = false

    [<Params(16, 128)>]
    member val Count = 0 with get, set

    /// A `while` loop over two `let mutable` locals.
    [<Benchmark(Baseline = true)>]
    member this.While() =
        let count = this.Count

        async2 {
            let mutable n = count
            let mutable sum = 0

            while n > 0 do
                sum <- sum + n
                n <- n - 1

            return sum
        }
        |> Run.async2

    /// A `while` loop with an `if` that awaits on a condition that is always false.
    [<Benchmark>]
    member this.WhileWithBranch() =
        let count = this.Count
        let yieldEachStep = yieldEachStep

        async2 {
            let mutable n = count
            let mutable sum = 0

            while n > 0 do
                if yieldEachStep then
                    do! Task.Yield()

                sum <- sum + n
                n <- n - 1

            return sum
        }
        |> Run.async2

    /// A `for` loop over a range.
    [<Benchmark>]
    member this.ForRange() =
        let count = this.Count

        async2 {
            let mutable sum = 0

            for i in 1 .. count do
                sum <- sum + i

            return sum
        }
        |> Run.async2

    /// Tail recursion that does not suspend: one frame for each step.
    [<Benchmark>]
    member this.TailRecursion() =
        let rec loop n sum : Async2<int> =
            async2 {
                if n = 0 then
                    return sum
                else
                    return! loop (n - 1) (sum + n)
            }

        loop this.Count 0 |> Run.async2
