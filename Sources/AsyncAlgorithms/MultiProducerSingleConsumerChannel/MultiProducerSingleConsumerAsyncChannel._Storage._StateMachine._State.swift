// ===----------------------------------------------------------------------===//
//
// This source file is part of the Swift Async Algorithms open source project
//
// Copyright (c) 2023 Apple Inc. and the Swift project authors
// Licensed under Apache License v2.0 with Runtime Library Exception
//
// See https://swift.org/LICENSE.txt for license information
//
// ===----------------------------------------------------------------------===//

// Changed by rule-forks from the original. The changes are in the history of this repository.

#if compiler(>=6.1)
    import DequeModule
    import Synchronization

    @available(macOS 15.0, iOS 18.0, watchOS 11.0, tvOS 18.0, visionOS 2.0, *)
    extension MultiProducerSingleConsumerAsyncChannel._Storage._StateMachine {
        @usableFromInline
        enum _State: ~Copyable {
            @usableFromInline
            struct Channeling: ~Copyable {
                @usableFromInline
                var backpressureStrategy: MultiProducerSingleConsumerAsyncChannel._InternalBackpressureStrategy

                @usableFromInline
                var iteratorInitialized: Bool

                @usableFromInline
                var sequenceInitialized: Bool

                @usableFromInline
                var onTerminations: _TinyArray<(UInt64, @Sendable () -> Void)>

                @usableFromInline
                var buffer: UniqueDeque<SendableConsumeOnceBox<Element>>

                @usableFromInline
                var consumerContinuation: UnsafeContinuation<Element?, Error>?

                @usableFromInline
                var suspendedProducers: UniqueDeque<(UInt64, _MultiProducerSingleConsumerSuspendedProducer)>

                @usableFromInline
                var cancelledAsyncProducers: UniqueDeque<UInt64>

                @usableFromInline
                var hasOutstandingDemand: Bool

                @usableFromInline
                var activeProducers: UInt64

                @usableFromInline
                var nextCallbackTokenID: UInt64

                @usableFromInline
                var _nextSourceID: UInt64

                var description: String {
                    "backpressure:\(self.backpressureStrategy.description) iteratorInitialized:\(self.iteratorInitialized) buffer:\(self.buffer.count) consumerContinuation:\(self.consumerContinuation == nil) producerContinuations:\(self.suspendedProducers.count) cancelledProducers:\(self.cancelledAsyncProducers.count) hasOutstandingDemand:\(self.hasOutstandingDemand)"
                }

                @inlinable
                init(
                    backpressureStrategy: MultiProducerSingleConsumerAsyncChannel._InternalBackpressureStrategy,
                    iteratorInitialized: Bool,
                    sequenceInitialized: Bool,
                    onTerminations: _TinyArray<(UInt64, @Sendable () -> Void)> = .init(),
                    buffer: consuming UniqueDeque<SendableConsumeOnceBox<Element>>,
                    consumerContinuation: UnsafeContinuation<Element?, Error>? = nil,
                    producerContinuations: consuming UniqueDeque<(UInt64, _MultiProducerSingleConsumerSuspendedProducer)>,
                    cancelledAsyncProducers: consuming UniqueDeque<UInt64>,
                    hasOutstandingDemand: Bool,
                    activeProducers: UInt64,
                    nextCallbackTokenID: UInt64,
                    nextSourceID: UInt64
                ) {
                    self.backpressureStrategy = backpressureStrategy
                    self.iteratorInitialized = iteratorInitialized
                    self.sequenceInitialized = sequenceInitialized
                    self.onTerminations = onTerminations
                    self.buffer = buffer
                    self.consumerContinuation = consumerContinuation
                    self.suspendedProducers = producerContinuations
                    self.cancelledAsyncProducers = cancelledAsyncProducers
                    self.hasOutstandingDemand = hasOutstandingDemand
                    self.activeProducers = activeProducers
                    self.nextCallbackTokenID = nextCallbackTokenID
                    self._nextSourceID = nextSourceID
                }

                @inlinable
                mutating func nextCallbackToken() -> UInt64 {
                    let id = self.nextCallbackTokenID
                    self.nextCallbackTokenID += 1
                    return id
                }

                @inlinable
                mutating func nextSourceID() -> UInt64 {
                    let id = self._nextSourceID
                    self._nextSourceID += 1
                    return id
                }
            }

            @usableFromInline
            struct SourceFinished: ~Copyable {
                @usableFromInline
                var iteratorInitialized: Bool

                @usableFromInline
                var sequenceInitialized: Bool

                @usableFromInline
                var buffer: UniqueDeque<SendableConsumeOnceBox<Element>>

                @usableFromInline
                var failure: Failure?

                @usableFromInline
                var onTerminations: _TinyArray<(UInt64, @Sendable () -> Void)>

                @usableFromInline
                var _nextSourceID: UInt64

                var description: String {
                    "iteratorInitialized:\(self.iteratorInitialized) buffer:\(self.buffer.count) failure:\(self.failure == nil)"
                }

                @inlinable
                init(
                    iteratorInitialized: Bool,
                    sequenceInitialized: Bool,
                    buffer: consuming UniqueDeque<SendableConsumeOnceBox<Element>>,
                    failure: Failure? = nil,
                    onTerminations: _TinyArray<(UInt64, @Sendable () -> Void)> = .init(),
                    nextSourceID: UInt64
                ) {
                    self.iteratorInitialized = iteratorInitialized
                    self.sequenceInitialized = sequenceInitialized
                    self.buffer = buffer
                    self.failure = failure
                    self.onTerminations = onTerminations
                    self._nextSourceID = nextSourceID
                }

                @inlinable
                mutating func nextSourceID() -> UInt64 {
                    let id = self._nextSourceID
                    self._nextSourceID += 1
                    return id
                }
            }

            @usableFromInline
            struct Finished: ~Copyable {
                @usableFromInline
                var iteratorInitialized: Bool

                @usableFromInline
                var sequenceInitialized: Bool

                @usableFromInline
                var sourceFinished: Bool

                var description: String {
                    "iteratorInitialized:\(self.iteratorInitialized) sourceFinished:\(self.sourceFinished)"
                }

                @inlinable
                init(
                    iteratorInitialized: Bool,
                    sequenceInitialized: Bool,
                    sourceFinished: Bool
                ) {
                    self.iteratorInitialized = iteratorInitialized
                    self.sequenceInitialized = sequenceInitialized
                    self.sourceFinished = sourceFinished
                }
            }

            case channeling(Channeling)

            case sourceFinished(SourceFinished)

            case finished(Finished)

            @usableFromInline
            var description: String {
                switch self {
                case .channeling(let channeling):
                    return "channeling \(channeling.description)"

                case .sourceFinished(let sourceFinished):
                    return "sourceFinished \(sourceFinished.description)"

                case .finished(let finished):
                    return "finished \(finished.description)"
                }
            }
        }
    }
#endif
