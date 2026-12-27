#if (os(macOS) || os(Linux)) && !DEBUG
    import AsyncAlgorithms
    import Benchmark
    import Testing

    // WHY: each body builds what it calls, so that the fork and the original are counted over the same whole.
    extension Allocations {
        @Test
        func `AsyncAdjacentPairsSequence by hand`() {
            Self.record("AsyncAdjacentPairsSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.adjacentPairs().makeAsyncIterator())
            }

            Self.record("AsyncAdjacentPairsSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.adjacentPairs().makeAsyncIterator()
                Benchmark.consume(await iterator.next())
            }
        }

        @Test
        func `AsyncBufferSequence by hand`() {
            Self.record("AsyncBufferSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.buffer(policy: .unbounded).makeAsyncIterator())
            }

            Self.record("AsyncBufferSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.buffer(policy: .unbounded).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncChain2Sequence by hand`() {
            Self.record("AsyncChain2Sequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume(chain([1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator())
            }

            Self.record("AsyncChain2Sequence.Iterator.next()", expected: 0) {
                var iterator = chain([1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncChain3Sequence by hand`() {
            Self.record("AsyncChain3Sequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume(chain([1, 2, 3].async, [1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator())
            }

            Self.record("AsyncChain3Sequence.Iterator.next()", expected: 0) {
                var iterator = chain([1, 2, 3].async, [1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncChunkedByGroupSequence by hand`() {
            Self.record("AsyncChunkedByGroupSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunked(by: { (a: Int, b: Int) in a < b }).makeAsyncIterator())
            }

            Self.record("AsyncChunkedByGroupSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.chunked(by: { (a: Int, b: Int) in a < b }).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncChunkedOnProjectionSequence by hand`() {
            Self.record("AsyncChunkedOnProjectionSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunked(on: { (a: Int) in a % 2 }).makeAsyncIterator())
            }

            Self.record("AsyncChunkedOnProjectionSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.chunked(on: { (a: Int) in a % 2 }).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncChunksOfCountOrSignalSequence by hand`() {
            Self.record("AsyncChunksOfCountOrSignalSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunks(ofCount: 2, or: [1].async).makeAsyncIterator())
            }

            Self.record("AsyncChunksOfCountOrSignalSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.chunks(ofCount: 2, or: [1].async).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncChunksOfCountSequence by hand`() {
            Self.record("AsyncChunksOfCountSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunks(ofCount: 2).makeAsyncIterator())
            }

            Self.record("AsyncChunksOfCountSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.chunks(ofCount: 2).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncCombineLatest2Sequence by hand`() {
            Self.record("AsyncCombineLatest2Sequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume(combineLatest([1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator())
            }

            Self.record("AsyncCombineLatest2Sequence.Iterator.next()", expected: 0) {
                var iterator = combineLatest([1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncCombineLatest3Sequence by hand`() {
            Self.record("AsyncCombineLatest3Sequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume(combineLatest([1, 2, 3].async, [1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator())
            }

            Self.record("AsyncCombineLatest3Sequence.Iterator.next()", expected: 0) {
                var iterator = combineLatest([1, 2, 3].async, [1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncCompactedSequence by hand`() {
            Self.record("AsyncCompactedSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, nil, 2].async.compacted().makeAsyncIterator())
            }

            Self.record("AsyncCompactedSequence.Iterator.next()", expected: 0) {
                var iterator = [1, nil, 2].async.compacted().makeAsyncIterator()
                Benchmark.consume(await iterator.next())
            }
        }

        @Test
        func `AsyncDebounceSequence by hand`() {
            Self.record("AsyncDebounceSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.debounce(for: .zero).makeAsyncIterator())
            }

            Self.record("AsyncDebounceSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.debounce(for: .zero).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncExclusiveReductionsSequence by hand`() {
            Self.record("AsyncExclusiveReductionsSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.reductions(0) { (a: Int, b: Int) async -> Int in a + b }.makeAsyncIterator())
            }

            Self.record("AsyncExclusiveReductionsSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.reductions(0) { (a: Int, b: Int) async -> Int in a + b }.makeAsyncIterator()
                Benchmark.consume(await iterator.next())
            }
        }

        @Test
        func `AsyncInclusiveReductionsSequence by hand`() {
            Self.record("AsyncInclusiveReductionsSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.reductions { (a: Int, b: Int) async -> Int in a + b }.makeAsyncIterator())
            }

            Self.record("AsyncInclusiveReductionsSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.reductions { (a: Int, b: Int) async -> Int in a + b }.makeAsyncIterator()
                Benchmark.consume(await iterator.next())
            }
        }

        @Test
        func `AsyncThrowingExclusiveReductionsSequence by hand`() {
            Self.record("AsyncThrowingExclusiveReductionsSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.reductions(0) { (a: Int, b: Int) async throws -> Int in a + b }.makeAsyncIterator())
            }

            Self.record("AsyncThrowingExclusiveReductionsSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.reductions(0) { (a: Int, b: Int) async throws -> Int in a + b }.makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncThrowingInclusiveReductionsSequence by hand`() {
            Self.record("AsyncThrowingInclusiveReductionsSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.reductions { (a: Int, b: Int) async throws -> Int in a + b }.makeAsyncIterator())
            }

            Self.record("AsyncThrowingInclusiveReductionsSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.reductions { (a: Int, b: Int) async throws -> Int in a + b }.makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncInterspersedSequence by hand`() {
            Self.record("AsyncInterspersedSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.interspersed(with: 0).makeAsyncIterator())
            }

            Self.record("AsyncInterspersedSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.interspersed(with: 0).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncThrowingInterspersedSequence by hand`() {
            Self.record("AsyncThrowingInterspersedSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.interspersed(with: { () throws -> Int in 0 }).makeAsyncIterator())
            }

            Self.record("AsyncThrowingInterspersedSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.interspersed(with: { () throws -> Int in 0 }).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncJoinedBySeparatorSequence by hand`() {
            Self.record("AsyncJoinedBySeparatorSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([[1].async, [2].async].async.joined(separator: [0].async).makeAsyncIterator())
            }

            Self.record("AsyncJoinedBySeparatorSequence.Iterator.next()", expected: 0) {
                var iterator = [[1].async, [2].async].async.joined(separator: [0].async).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncJoinedSequence by hand`() {
            Self.record("AsyncJoinedSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([[1].async, [2].async].async.joined().makeAsyncIterator())
            }

            Self.record("AsyncJoinedSequence.Iterator.next()", expected: 0) {
                var iterator = [[1].async, [2].async].async.joined().makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncMerge2Sequence by hand`() {
            Self.record("AsyncMerge2Sequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume(merge([1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator())
            }

            Self.record("AsyncMerge2Sequence.Iterator.next()", expected: 0) {
                var iterator = merge([1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncMerge3Sequence by hand`() {
            Self.record("AsyncMerge3Sequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume(merge([1, 2, 3].async, [1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator())
            }

            Self.record("AsyncMerge3Sequence.Iterator.next()", expected: 0) {
                var iterator = merge([1, 2, 3].async, [1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncRemoveDuplicatesSequence by hand`() {
            Self.record("AsyncRemoveDuplicatesSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.removeDuplicates().makeAsyncIterator())
            }

            Self.record("AsyncRemoveDuplicatesSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.removeDuplicates().makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncThrowingRemoveDuplicatesSequence by hand`() {
            Self.record("AsyncThrowingRemoveDuplicatesSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.removeDuplicates(by: { (a: Int, b: Int) async throws -> Bool in a == b }).makeAsyncIterator())
            }

            Self.record("AsyncThrowingRemoveDuplicatesSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.removeDuplicates(by: { (a: Int, b: Int) async throws -> Bool in a == b }).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncSyncSequence by hand`() {
            Self.record("AsyncSyncSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async.makeAsyncIterator())
            }

            Self.record("AsyncSyncSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async.makeAsyncIterator()
                Benchmark.consume(await iterator.next())
            }
        }

        @Test
        func `AsyncZip2Sequence by hand`() {
            Self.record("AsyncZip2Sequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume(zip([1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator())
            }

            Self.record("AsyncZip2Sequence.Iterator.next()", expected: 0) {
                var iterator = zip([1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncZip3Sequence by hand`() {
            Self.record("AsyncZip3Sequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume(zip([1, 2, 3].async, [1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator())
            }

            Self.record("AsyncZip3Sequence.Iterator.next()", expected: 0) {
                var iterator = zip([1, 2, 3].async, [1, 2, 3].async, [1, 2, 3].async).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncTimerSequence by hand`() {
            Self.record("AsyncTimerSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume(AsyncTimerSequence.repeating(every: .zero).makeAsyncIterator())
            }

            Self.record("AsyncTimerSequence.Iterator.next()", expected: 0) {
                var iterator = AsyncTimerSequence.repeating(every: .zero).makeAsyncIterator()
                Benchmark.consume(await iterator.next())
            }
        }

        @Test
        func `_AsyncThrottleSequence by hand`() {
            Self.record("_AsyncThrottleSequence.makeAsyncIterator()", expected: 0) {
                Benchmark.consume([1, 2, 3].async._throttle(for: .zero).makeAsyncIterator())
            }

            Self.record("_AsyncThrottleSequence.Iterator.next()", expected: 0) {
                var iterator = [1, 2, 3].async._throttle(for: .zero).makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `async property by hand`() {
            Self.record("Sequence.async", expected: 0) {
                Benchmark.consume([1, 2, 3].async)
            }
        }

        @Test
        func `timer makers by hand`() {
            Self.record("AsyncTimerSequence.init(interval:tolerance:clock:)", expected: 0) {
                Benchmark.consume(AsyncTimerSequence(interval: .seconds(1), clock: ContinuousClock()))
            }

            Self.record("AsyncTimerSequence.repeating(every:tolerance:)", expected: 0) {
                Benchmark.consume(AsyncTimerSequence.repeating(every: .seconds(1)))
            }

            Self.record("AsyncTimerSequence.repeating(every:tolerance:clock:)", expected: 0) {
                Benchmark.consume(AsyncTimerSequence.repeating(every: .seconds(1), clock: ContinuousClock()))
            }
        }

        @Test
        func `chunks by a timer by hand`() {
            Self.record("AsyncSequence.chunked(by: AsyncTimerSequence<C>)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunked(by: AsyncTimerSequence.repeating(every: .seconds(1), clock: ContinuousClock())))
            }

            Self.record("AsyncSequence.chunked(by: AsyncTimerSequence<C>, into: Collected.Type)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunked(by: AsyncTimerSequence.repeating(every: .seconds(1), clock: ContinuousClock()), into: ContiguousArray<Int>.self))
            }

            Self.record("AsyncSequence.chunks(ofCount: Int, or: AsyncTimerSequence<C>)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunks(ofCount: 2, or: AsyncTimerSequence.repeating(every: .seconds(1), clock: ContinuousClock())))
            }

            Self.record("AsyncSequence.chunks(ofCount: Int, or: AsyncTimerSequence<C>, into: Collected.Type)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunks(ofCount: 2, or: AsyncTimerSequence.repeating(every: .seconds(1), clock: ContinuousClock()), into: ContiguousArray<Int>.self))
            }
        }

        @Test
        func `chunks by a signal by hand`() {
            Self.record("AsyncSequence.chunked(by: Signal)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunked(by: [1].async))
            }

            Self.record("AsyncSequence.chunked(by: Signal, into: Collected.Type)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunked(by: [1].async, into: ContiguousArray<Int>.self))
            }

            Self.record("AsyncSequence.chunks(ofCount: Int, or: Signal)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunks(ofCount: 2, or: [1].async))
            }

            Self.record("AsyncSequence.chunks(ofCount: Int, or: Signal, into: Collected.Type)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunks(ofCount: 2, or: [1].async, into: ContiguousArray<Int>.self))
            }
        }

        @Test
        func `chunks into a collection by hand`() {
            Self.record("AsyncSequence.chunked(into:by:)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunked(into: ContiguousArray<Int>.self, by: { (a: Int, b: Int) in a < b }))
            }

            Self.record("AsyncSequence.chunks(ofCount:into:)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.chunks(ofCount: 2, into: ContiguousArray<Int>.self))
            }
        }

        @Test
        func `operators by hand`() {
            Self.record("AsyncSequence.compacted()", expected: 0) {
                Benchmark.consume([1, nil, 2].async.compacted())
            }

            Self.record("AsyncSequence.debounce(for:tolerance:)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.debounce(for: .zero))
            }

            Self.record("AsyncSequence.debounce(for:tolerance:clock:)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.debounce(for: .zero, clock: ContinuousClock()))
            }

            Self.record("AsyncSequence.flatMapLatest(_:)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.flatMapLatest { (_: Int) in [1].async })
            }

            Self.record("AsyncSequence.interspersed(every: Int, with: () async -> Element)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.interspersed(every: 1, with: { () async -> Int in 0 }))
            }

            Self.record("AsyncSequence.interspersed(every: Int, with: () async throws -> Element)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.interspersed(every: 1, with: { () async throws -> Int in 0 }))
            }

            Self.record("AsyncSequence.interspersed(every: Int, with: () throws -> Element)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.interspersed(every: 1, with: { () throws -> Int in 0 }))
            }

            Self.record("AsyncSequence.mapError(_: (AsyncSequence.Failure) -> MappedError) where MappedError: Error, Self.Element: Sendable, Self: Sendable", expected: 0) {
                Benchmark.consume([1, 2, 3].async.mapError { (_: Never) -> CancellationError in CancellationError() })
            }

            Self.record("AsyncSequence.reductions(_: (Element, Element) async throws -> Element)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.reductions { (a: Int, b: Int) async throws -> Int in a + b })
            }

            Self.record("AsyncSequence.removeDuplicates(by: (Element, Element) async throws -> Bool)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.removeDuplicates(by: { (a: Int, b: Int) async throws -> Bool in a == b }))
            }

            Self.record("AsyncSequence.share(bufferingPolicy:)", expected: 0) {
                Benchmark.consume([1, 2, 3].async.share(bufferingPolicy: .bounded(1)))
            }
        }

        @Test
        func `collections from a sequence by hand`() {
            Self.record("RangeReplaceableCollection.init(_:)", expected: 0) {
                Benchmark.consume(await ContiguousArray<Int>([1, 2, 3].async))
            }

            Self.record("SetAlgebra.init(_:)", expected: 0) {
                Benchmark.consume(await Set<Int>([1, 2, 3].async))
            }
        }

        @Test
        func `bytes by hand`() {
            Self.record("AsyncBufferedByteIterator.next()", expected: 0) {
                var iterator = AsyncBufferedByteIterator(capacity: 4) { _ in 0 }
                Benchmark.consume(try? await iterator.next())
            }
        }

        @Test
        func `AsyncChannel by hand`() {
            Self.record("AsyncChannel.Iterator.next()", expected: 0) {
                let channel = AsyncChannel<Int>()
                channel.finish()
                var iterator = channel.makeAsyncIterator()
                Benchmark.consume(await iterator.next())
            }

            Self.record("AsyncChannel.send(_:)", expected: 0) {
                let channel = AsyncChannel<Int>()
                channel.finish()
                await channel.send(1)
            }
        }

        @Test
        func `AsyncThrowingChannel by hand`() {
            Self.record("AsyncThrowingChannel.Iterator.next()", expected: 0) {
                let channel = AsyncThrowingChannel<Int, any Error>()
                channel.finish()
                var iterator = channel.makeAsyncIterator()
                Benchmark.consume(try? await iterator.next())
            }

            Self.record("AsyncThrowingChannel.send(_:)", expected: 0) {
                let channel = AsyncThrowingChannel<Int, any Error>()
                channel.finish()
                await channel.send(1)
            }

            Self.record("AsyncThrowingChannel.fail(_:)", expected: 0) {
                AsyncThrowingChannel<Int, any Error>().fail(CancellationError())
            }
        }

        @Test
        func `channel making by hand`() {
            Self.record("MultiProducerSingleConsumerAsyncChannel.makeChannel(of:throwing:backpressureStrategy:)", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                _ = made.takeChannel()
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.ChannelAndStream.takeChannel()", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                _ = made.takeChannel()
            }
        }

        @Test
        func `channel reading by hand`() {
            Self.record("MultiProducerSingleConsumerAsyncChannel.next(isolation:)", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                var channel = made.takeChannel()
                made.source.finish()
                Benchmark.consume(await channel.next())
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.elements()", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                let channel = made.takeChannel()
                Benchmark.consume(channel.elements())
            }
        }

        @Test
        func `source by hand`() {
            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.setOnTerminationCallback(_:)", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                made.source.setOnTerminationCallback {}
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.makeAdditionalSource()", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                _ = made.source.makeAdditionalSource()
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.send(_: Element)", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                do { _ = try made.source.send(1) } catch {}
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.send(contentsOf: S) where Element == S.Element, Element: Copyable, S: Sequence", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                do { _ = try made.source.send(contentsOf: [1, 2]) } catch {}
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.send(contentsOf: S) where Element == S.Element, Element: Copyable, Element: Sendable, S: AsyncSequence, S: Sendable", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                do { try await made.source.send(contentsOf: [1, 2].async) } catch {}
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.send(_:onProduceMore:)", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                made.source.send(1, onProduceMore: { _ in })
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.send(contentsOf:onProduceMore:)", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                made.source.send(contentsOf: [1, 2], onProduceMore: { _ in })
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.finish(throwing:)", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 2, high: 4))
                made.source.finish()
            }
        }

        @Test
        func `callback handle by hand`() {
            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.SendResult.CallbackHandle.enqueueCallback(onProduceMore:)", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 1, high: 1))
                do {
                    switch try made.source.send(1) {
                    case .produceMore: break
                    case .enqueueCallback(var handle):
                        handle.enqueueCallback(onProduceMore: { _ in })
                    }
                } catch {}
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.SendResult.CallbackHandle.cancelCallback()", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 1, high: 1))
                do {
                    switch try made.source.send(1) {
                    case .produceMore: break
                    case .enqueueCallback(var handle):
                        handle.cancelCallback()
                    }
                } catch {}
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.SendResult.CallbackHandle.==(_:_:)", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 1, high: 1))
                do {
                    switch try made.source.send(1) {
                    case .produceMore: break
                    case .enqueueCallback(var handle):
                        Benchmark.consume(handle == handle)
                    }
                } catch {}
            }

            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.SendResult.CallbackHandle.hash(into:)", expected: 0) {
                var made = MultiProducerSingleConsumerAsyncChannel<Int, Never>.makeChannel(backpressureStrategy: .watermark(low: 1, high: 1))
                do {
                    switch try made.source.send(1) {
                    case .produceMore: break
                    case .enqueueCallback(var handle):
                        var hasher = Hasher()
                        handle.hash(into: &hasher)
                        Benchmark.consume(hasher.finalize())
                    }
                } catch {}
            }
        }
    }
#endif
