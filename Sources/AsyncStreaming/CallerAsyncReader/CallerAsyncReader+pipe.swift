// ===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Async Algorithms open source project
//
// Copyright (c) 2026 Apple Inc. and the Swift project authors
// Licensed under Apache License v2.0 with Runtime Library Exception
//
// See https://swift.org/LICENSE.txt for license information
//
// ===----------------------------------------------------------------------===//

// Changed by rule-forks from the original. The changes are in the history of this repository.

#if UnstableAsyncStreaming && compiler(>=6.4)

    import ContainersPreview
    import BasicContainers

    @available(macOS 27.0, iOS 27.0, watchOS 27.0, tvOS 27.0, visionOS 27.0, *)
    extension CallerAsyncReader where Self: ~Copyable, Self: ~Escapable, Self.ReadElement: ~Copyable {
        public consuming func pipe<Writer>(
            into writer: consuming Writer
        ) async throws(EitherError<Writer.WriteFailure, ReadFailure>)
        where
            Writer: AsyncWriter & ~Copyable,
            Writer.WriteElement == ReadElement,
            Writer.FinalElement == FinalElement
        {
            var reader = self
            var writerOpt: Writer? = .some(writer)
            var done = false
            while !done {
                var pendingFinal: FinalElement? = nil
                try await writerOpt?
                    .write { (buffer: inout Writer.Buffer) throws(ReadFailure) in
                        pendingFinal = try await reader.read(into: &buffer)
                    }
                if let final = pendingFinal {
                    guard let w = writerOpt.take() else { preconditionFailure("The writer finished twice") }
                    do throws(Writer.WriteFailure) {
                        try await w.finish(finalElement: final)
                    } catch {
                        throw .first(error)
                    }
                    done = true
                }
            }
        }

        public consuming func pipe<Writer>(
            bufferingInto writer: consuming Writer,
            intermediateCapacity: Int
        ) async throws(EitherError<ReadFailure, Writer.WriteFailure>)
        where
            Writer: CallerAsyncWriter & ~Copyable,
            Writer.WriteElement == ReadElement,
            Writer.FinalElement == FinalElement
        {
            var reader = self
            var writerOpt: Writer? = .some(writer)
            var buffer = UniqueArray<ReadElement>(minimumCapacity: intermediateCapacity)
            var done = false
            while !done {
                let final: FinalElement?
                do throws(ReadFailure) {
                    final = try await reader.read(into: &buffer)
                } catch {
                    _destroyOutOfLine(buffer)
                    throw .first(error)
                }
                if let final {
                    guard let w = writerOpt.take() else { preconditionFailure("The writer finished twice") }
                    do throws(Writer.WriteFailure) {
                        try await w.finish(buffer: &buffer, finalElement: final)
                    } catch {
                        _destroyOutOfLine(buffer)
                        throw .second(error)
                    }
                    done = true
                } else if buffer.count > 0 {
                    do throws(Writer.WriteFailure) {
                        try await writerOpt?.write(buffer: &buffer)
                        assert(buffer.count == 0, "CallerAsyncWriter must drain the buffer during write(buffer:)")
                    } catch {
                        _destroyOutOfLine(buffer)
                        throw .second(error)
                    }
                }
            }
            _destroyOutOfLine(buffer)
        }
    }

    @available(macOS 27.0, iOS 27.0, watchOS 27.0, tvOS 27.0, visionOS 27.0, *)
    @inline(never)
    private func _destroyOutOfLine<Element: ~Copyable>(_: consuming UniqueArray<Element>) {}
#endif
