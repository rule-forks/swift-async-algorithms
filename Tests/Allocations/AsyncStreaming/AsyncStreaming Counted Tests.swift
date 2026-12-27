#if (os(macOS) || os(Linux)) && !DEBUG
    import AsyncStreaming
    import BasicContainers
    import Benchmark
    import ContainersPreview
    import Testing

    private struct Source_Reader: ~Copyable, AsyncReader {
        typealias ReadElement = Int
        typealias Buffer = UniqueArray<Int>
        typealias ReadFailure = Never
        typealias FinalElement = Void

        mutating func read<Return: ~Copyable, Failure: Error>(
            body: (inout UniqueArray<Int>, Void?) async throws(Failure) -> Return
        ) async throws(EitherError<Never, Failure>) -> Return {
            var buffer = UniqueArray<Int>(minimumCapacity: 4)
            buffer.append(1)
            do { return try await body(&buffer, .some(())) } catch { throw .second(error) }
        }
    }

    private struct Sink_Writer: ~Copyable, AsyncWriter {
        typealias WriteElement = Int
        typealias Buffer = UniqueArray<Int>
        typealias WriteFailure = Never
        typealias FinalElement = Void

        mutating func write<Return: ~Copyable, Failure: Error>(
            _ body: (inout UniqueArray<Int>) async throws(Failure) -> Return
        ) async throws(EitherError<Never, Failure>) -> Return {
            var buffer = UniqueArray<Int>(minimumCapacity: 4)
            do { return try await body(&buffer) } catch { throw .second(error) }
        }

        consuming func finish(finalElement: consuming Void) async throws(Never) {}
    }

    private struct Source_Caller_Reader: ~Copyable, CallerAsyncReader {
        typealias ReadElement = Int
        typealias ReadFailure = Never
        typealias FinalElement = Void

        mutating func read<Buffer: RangeReplaceableContainer<Int> & ~Copyable>(
            into buffer: inout Buffer
        ) async throws(Never) -> Void? where Buffer.Element: ~Copyable {
            buffer.append(1)
            return .some(())
        }
    }

    private struct Sink_Caller_Writer: ~Copyable, CallerAsyncWriter {
        typealias WriteElement = Int
        typealias WriteFailure = Never
        typealias FinalElement = Void

        mutating func write<Buffer: RangeReplaceableContainer<Int> & ~Copyable>(
            buffer: inout Buffer
        ) async throws(Never) where Buffer.Element: ~Copyable {
            var consumer = buffer.consumeAll()
            while consumer.next() != nil {}
        }

        consuming func finish<Buffer: RangeReplaceableContainer<Int> & ~Copyable>(
            buffer: inout Buffer,
            finalElement: consuming Void
        ) async throws(Never) where Buffer.Element: ~Copyable {
            var consumer = buffer.consumeAll()
            while consumer.next() != nil {}
        }
    }

    private func filled() -> UniqueArray<Int> {
        var buffer = UniqueArray<Int>(minimumCapacity: 4)
        buffer.append(1)
        return buffer
    }

    private typealias Channel = MultiProducerSingleConsumerAsyncChannel<Int, Void, Never>
    private typealias Duplex = DuplexAsyncChannel<Int, Void, CancellationError>

    // WHY: each body builds what it calls, so that the fork and the original are counted over the same whole.
    extension Allocations {
        @Test
        func `reader by hand`() {
            Self.record("AsyncReader.collect(into:)", expected: 0) {
                var target = UniqueArray<Int>(minimumCapacity: 4)
                try? await Source_Reader().collect(into: &target)
            }
            Self.record("AsyncReader.collect(exactlyInto:)", expected: 0) {
                var target = UniqueArray<Int>(minimumCapacity: 1)
                try? await Source_Reader().collect(exactlyInto: &target)
            }
            Self.record("AsyncReader.collect(into:maximumSize:)", expected: 0) {
                var target = UniqueArray<Int>(minimumCapacity: 4)
                try? await Source_Reader().collect(into: &target, maximumSize: 4)
            }
            Self.record("AsyncReader.forEachBuffer(body: (inout Buffer) async -> Void)", expected: 0) {
                try? await Source_Reader().forEachBuffer { (_: inout UniqueArray<Int>) async -> Void in }
            }
            Self.record("AsyncReader.forEachBuffer(body: (inout Buffer) async throws(Failure) -> Void)", expected: 0) {
                try? await Source_Reader().forEachBuffer { (_: inout UniqueArray<Int>) async throws(CancellationError) -> Void in }
            }
            Self.record("AsyncReader.pipe(into:)", expected: 0) {
                try? await Source_Reader().pipe(into: Sink_Caller_Writer())
            }
            Self.record("AsyncReader.pipe(copyingInto:)", expected: 0) {
                try? await Source_Reader().pipe(copyingInto: Sink_Writer())
            }
        }

        @Test
        func `caller reader by hand`() {
            Self.record("CallerAsyncReader.pipe(into:)", expected: 0) {
                try? await Source_Caller_Reader().pipe(into: Sink_Writer())
            }
            Self.record("CallerAsyncReader.pipe(bufferingInto:intermediateCapacity:)", expected: 0) {
                try? await Source_Caller_Reader().pipe(bufferingInto: Sink_Caller_Writer(), intermediateCapacity: 4)
            }
        }

        @Test
        func `writers by hand`() {
            Self.record("AsyncWriter.finish()", expected: 0) {
                await Sink_Writer().finish()
            }
            Self.record("AsyncWriter.asCallerAsyncWriter()", expected: 0) {
                _ = Sink_Writer().asCallerAsyncWriter()
            }
            Self.record("AsyncWriterCallerAsyncWriterAdapter.write(buffer:)", expected: 0) {
                var writer = Sink_Writer().asCallerAsyncWriter()
                var buffer = filled()
                try? await writer.write(buffer: &buffer)
            }
            Self.record("AsyncWriterCallerAsyncWriterAdapter.finish(buffer:finalElement:)", expected: 0) {
                let writer = Sink_Writer().asCallerAsyncWriter()
                var buffer = filled()
                try? await writer.finish(buffer: &buffer, finalElement: ())
            }
            Self.record("CallerAsyncWriter.finish()", expected: 0) {
                await Sink_Caller_Writer().finish()
            }
            Self.record("CallerAsyncWriter.asAsyncWriter(initialCapacity:)", expected: 0) {
                _ = Sink_Caller_Writer().asAsyncWriter(initialCapacity: 4)
            }
            Self.record("CallerAsyncWriter.asAsyncWriter(bufferOf:initialCapacity:)", expected: 0) {
                _ = Sink_Caller_Writer().asAsyncWriter(bufferOf: UniqueArray<Int>.self, initialCapacity: 4)
            }
            Self.record("CallerAsyncWriterAsyncWriterAdapter.write(_:)", expected: 0) {
                var writer = Sink_Caller_Writer().asAsyncWriter(initialCapacity: 4)
                try? await writer.write { (buffer: inout UniqueArray<Int>) async -> Void in buffer.append(1) }
            }
            Self.record("CallerAsyncWriterAsyncWriterAdapter.finish(finalElement:)", expected: 0) {
                let writer = Sink_Caller_Writer().asAsyncWriter(initialCapacity: 4)
                try? await writer.finish(finalElement: ())
            }
        }

        @Test
        func `channel source by hand`() {
            Self.record("MultiProducerSingleConsumerAsyncChannel.withChannel(of:throwing:backpressureStrategy:isolation:body:)", expected: 0) {
                await Channel.withChannel(of: Int.self, backpressureStrategy: .watermark(low: 2, high: 4)) { _, _ in }
            }
            Self.record("MultiProducerSingleConsumerAsyncChannel.withChannel(of:withFinalElement:throwing:backpressureStrategy:isolation:body:)", expected: 0) {
                await MultiProducerSingleConsumerAsyncChannel<Int, Int, Never>.withChannel(
                    of: Int.self,
                    withFinalElement: Int.self,
                    backpressureStrategy: .watermark(low: 2, high: 4)
                ) { _, _ in }
            }
            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.setOnTerminationCallback(_:)", expected: 0) {
                await Channel.withChannel(of: Int.self, backpressureStrategy: .watermark(low: 2, high: 4)) { _, source in
                    source.setOnTerminationCallback {}
                }
            }
            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.clone()", expected: 0) {
                await Channel.withChannel(of: Int.self, backpressureStrategy: .watermark(low: 2, high: 4)) { _, source in
                    var source = source
                    _ = source.clone()
                }
            }
            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.write(buffer:)", expected: 0) {
                await Channel.withChannel(of: Int.self, backpressureStrategy: .watermark(low: 2, high: 4)) { _, source in
                    var source = source
                    var buffer = filled()
                    try? await source.write(buffer: &buffer)
                }
            }
            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.finish()", expected: 0) {
                await Channel.withChannel(of: Int.self, backpressureStrategy: .watermark(low: 2, high: 4)) { _, source in
                    source.finish()
                }
            }
            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.finish(finalElement:)", expected: 0) {
                await Channel.withChannel(of: Int.self, backpressureStrategy: .watermark(low: 2, high: 4)) { _, source in
                    source.finish(finalElement: ())
                }
            }
            Self.record("MultiProducerSingleConsumerAsyncChannel.Source.finish(throwing:)", expected: 0) {
                await MultiProducerSingleConsumerAsyncChannel<Int, Void, CancellationError>.withChannel(
                    of: Int.self,
                    throwing: CancellationError.self,
                    backpressureStrategy: .watermark(low: 2, high: 4)
                ) { _, source in
                    source.finish(throwing: CancellationError())
                }
            }
            Self.record("MultiProducerSingleConsumerAsyncChannel.read(body:)", expected: 0) {
                await Channel.withChannel(of: Int.self, backpressureStrategy: .watermark(low: 2, high: 4)) { channel, source in
                    var channel = channel
                    source.finish()
                    try? await channel.read { _, _ in }
                }
            }
        }

        @Test
        func `duplex by hand`() {
            Self.record("DuplexAsyncChannel.withDuplex(of:throwing:backpressureStrategy:isolation:body:)", expected: 0) {
                await DuplexAsyncChannel<Int, Void, Never>.withDuplex(of: Int.self, backpressureStrategy: .watermark(low: 2, high: 4)) { _, _, _, _ in }
            }
            Self.record("DuplexAsyncChannel.withDuplex(of:withFinalElement:throwing:backpressureStrategy:isolation:body:)", expected: 0) {
                await DuplexAsyncChannel<Int, Int, Never>.withDuplex(
                    of: Int.self,
                    withFinalElement: Int.self,
                    backpressureStrategy: .watermark(low: 2, high: 4)
                ) { _, _, _, _ in }
            }
            Self.record("DuplexAsyncChannel.Writer.setOnTerminationCallback(_:)", expected: 0) {
                await Duplex.withDuplex(of: Int.self, throwing: CancellationError.self, backpressureStrategy: .watermark(low: 2, high: 4)) { writer, _, _, _ in
                    writer.setOnTerminationCallback {}
                }
            }
            Self.record("DuplexAsyncChannel.Writer.clone()", expected: 0) {
                await Duplex.withDuplex(of: Int.self, throwing: CancellationError.self, backpressureStrategy: .watermark(low: 2, high: 4)) { writer, _, _, _ in
                    var writer = writer
                    _ = writer.clone()
                }
            }
            Self.record("DuplexAsyncChannel.Writer.write(buffer:)", expected: 0) {
                await Duplex.withDuplex(of: Int.self, throwing: CancellationError.self, backpressureStrategy: .watermark(low: 2, high: 4)) { writer, _, _, _ in
                    var writer = writer
                    var buffer = filled()
                    try? await writer.write(buffer: &buffer)
                }
            }
            Self.record("DuplexAsyncChannel.Writer.finish()", expected: 0) {
                await Duplex.withDuplex(of: Int.self, throwing: CancellationError.self, backpressureStrategy: .watermark(low: 2, high: 4)) { writer, _, _, _ in
                    try? await writer.finish()
                }
            }
            Self.record("DuplexAsyncChannel.Writer.finish(finalElement:)", expected: 0) {
                await Duplex.withDuplex(of: Int.self, throwing: CancellationError.self, backpressureStrategy: .watermark(low: 2, high: 4)) { writer, _, _, _ in
                    writer.finish(finalElement: ())
                }
            }
            Self.record("DuplexAsyncChannel.Writer.finish(throwing:)", expected: 0) {
                await Duplex.withDuplex(of: Int.self, throwing: CancellationError.self, backpressureStrategy: .watermark(low: 2, high: 4)) { writer, _, _, _ in
                    writer.finish(throwing: CancellationError())
                }
            }
            Self.record("DuplexAsyncChannel.Writer.finish(buffer:finalElement:)", expected: 0) {
                await Duplex.withDuplex(of: Int.self, throwing: CancellationError.self, backpressureStrategy: .watermark(low: 2, high: 4)) { writer, _, _, _ in
                    var buffer = filled()
                    try? await writer.finish(buffer: &buffer, finalElement: ())
                }
            }
            Self.record("DuplexAsyncChannel.Reader.read(body:)", expected: 0) {
                await Duplex.withDuplex(of: Int.self, throwing: CancellationError.self, backpressureStrategy: .watermark(low: 2, high: 4)) { writer, _, _, reader in
                    var reader = reader
                    writer.finish(finalElement: ())
                    try? await reader.read { _, _ in }
                }
            }
        }
    }
#endif
