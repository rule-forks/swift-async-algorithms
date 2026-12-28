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
    extension MultiProducerSingleConsumerAsyncChannel._Storage {
        @usableFromInline
        struct _StateMachine: ~Copyable {
            @usableFromInline
            var _state: _State

            @usableFromInline
            init(
                backpressureStrategy: MultiProducerSingleConsumerAsyncChannel._InternalBackpressureStrategy
            ) {
                self._state = .channeling(
                    .init(
                        backpressureStrategy: backpressureStrategy,
                        iteratorInitialized: false,
                        sequenceInitialized: false,
                        buffer: .init(),
                        producerContinuations: .init(),
                        cancelledAsyncProducers: .init(),
                        hasOutstandingDemand: true,
                        activeProducers: 0,
                        nextCallbackTokenID: 0,
                        nextSourceID: 0
                    )
                )
            }

            @inlinable
            init(state: consuming _State) {
                self._state = state
            }

            @usableFromInline
            enum SetOnTerminationCallback: Sendable {
                case callOnTermination(
                    @Sendable () -> Void
                )
            }
            @inlinable
            mutating func setOnTerminationCallback(
                sourceID: UInt64,
                callback: (@Sendable () -> Void)?
            ) -> SetOnTerminationCallback? {
                switch consume self._state {
                case .channeling(var channeling):
                    if let callback {
                        if let index = channeling.onTerminations.firstIndex(where: { $0.0 == sourceID }) {
                            channeling.onTerminations[index] = (sourceID, callback)
                        } else {
                            channeling.onTerminations.append((sourceID, callback))
                        }
                    } else {
                        channeling.onTerminations.removeAll(where: { $0.0 == sourceID })
                    }

                    self = .init(state: .channeling(channeling))
                    return .none

                case .sourceFinished(var sourceFinished):
                    if let callback {
                        if let index = sourceFinished.onTerminations.firstIndex(where: { $0.0 == sourceID }) {
                            sourceFinished.onTerminations[index] = (sourceID, callback)
                        } else {
                            sourceFinished.onTerminations.append((sourceID, callback))
                        }
                    } else {
                        sourceFinished.onTerminations.removeAll(where: { $0.0 == sourceID })
                    }

                    self = .init(state: .sourceFinished(sourceFinished))
                    return .none

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    guard let callback else {
                        return .none
                    }
                    return .callOnTermination(callback)
                }
            }

            @inlinable
            mutating func sourceInitialized() -> UInt64 {
                switch consume self._state {
                case .channeling(var channeling):
                    channeling.activeProducers += 1
                    let sourceID = channeling.nextSourceID()
                    self = .init(state: .channeling(channeling))
                    return sourceID

                case .sourceFinished(var sourceFinished):
                    let sourceID = sourceFinished.nextSourceID()
                    self = .init(state: .sourceFinished(sourceFinished))
                    return sourceID

                case .finished(let finished):
                    self = .init(state: .finished(finished))
                    return .max
                }
            }

            @usableFromInline
            enum SourceDeinitialized: Sendable {
                case resumeConsumerAndCallOnTerminations(
                    consumerContinuation: UnsafeContinuation<Element?, Error>,
                    failure: Failure?,
                    onTerminations: _TinyArray<(UInt64, @Sendable () -> Void)>
                )
            }

            @inlinable
            mutating func sourceDeinitialized() -> SourceDeinitialized? {
                switch consume self._state {
                case .channeling(var channeling):
                    channeling.activeProducers -= 1

                    guard channeling.activeProducers == 0 else {
                        self = .init(state: .channeling(channeling))

                        return nil
                    }

                    guard let consumerContinuation = channeling.consumerContinuation else {
                        self = .init(
                            state: .sourceFinished(
                                .init(
                                    iteratorInitialized: channeling.iteratorInitialized,
                                    sequenceInitialized: channeling.sequenceInitialized,
                                    buffer: channeling.buffer,
                                    failure: nil,
                                    onTerminations: channeling.onTerminations,
                                    nextSourceID: channeling._nextSourceID
                                )
                            )
                        )

                        return nil
                    }
                    precondition(channeling.buffer.isEmpty, "Expected an empty buffer")

                    self = .init(
                        state: .finished(
                            .init(
                                iteratorInitialized: channeling.iteratorInitialized,
                                sequenceInitialized: channeling.sequenceInitialized,
                                sourceFinished: true
                            )
                        )
                    )

                    return .resumeConsumerAndCallOnTerminations(
                        consumerContinuation: consumerContinuation,
                        failure: nil,
                        onTerminations: channeling.onTerminations
                    )

                case .sourceFinished(let sourceFinished):
                    self = .init(state: .sourceFinished(sourceFinished))

                    return .none

                case .finished(var finished):
                    finished.sourceFinished = true
                    self = .init(state: .finished(finished))
                    return .none
                }
            }

            @inlinable
            mutating func sequenceInitialized() {
                switch consume self._state {
                case .channeling(var channeling):
                    channeling.sequenceInitialized = true
                    self = .init(state: .channeling(channeling))

                case .sourceFinished(var sourceFinished):
                    sourceFinished.sequenceInitialized = true
                    self = .init(state: .sourceFinished(sourceFinished))

                case .finished(var finished):
                    finished.sequenceInitialized = true
                    self = .init(state: .finished(finished))
                }
            }

            @usableFromInline
            enum ChannelOrSequenceDeinitializedAction: Sendable {
                case callOnTerminations(_TinyArray<(UInt64, @Sendable () -> Void)>)
                case failProducersAndCallOnTerminations(
                    _TinyArray<_MultiProducerSingleConsumerSuspendedProducer>,
                    _TinyArray<(UInt64, @Sendable () -> Void)>
                )
            }

            @inlinable
            mutating func sequenceDeinitialized() -> ChannelOrSequenceDeinitializedAction? {
                switch consume self._state {
                case .channeling(var channeling):
                    guard channeling.iteratorInitialized else {
                        precondition(channeling.sequenceInitialized, "Sequence was not initialized")
                        self = .init(
                            state: .finished(
                                .init(
                                    iteratorInitialized: false,
                                    sequenceInitialized: true,
                                    sourceFinished: false
                                )
                            )
                        )

                        return .failProducersAndCallOnTerminations(
                            channeling.suspendedProducers._drainContinuations(),
                            channeling.onTerminations
                        )
                    }
                    self = .init(state: .channeling(channeling))

                    return .none

                case .sourceFinished(let sourceFinished):
                    guard sourceFinished.iteratorInitialized else {
                        precondition(sourceFinished.sequenceInitialized, "Sequence was not initialized")
                        self = .init(
                            state: .finished(
                                .init(
                                    iteratorInitialized: false,
                                    sequenceInitialized: true,
                                    sourceFinished: true
                                )
                            )
                        )

                        return .callOnTerminations(sourceFinished.onTerminations)
                    }
                    self = .init(state: .sourceFinished(sourceFinished))

                    return .none

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    return .none
                }
            }

            @inlinable
            mutating func channelDeinitialized() -> ChannelOrSequenceDeinitializedAction? {
                switch consume self._state {
                case .channeling(var channeling):
                    guard channeling.sequenceInitialized else {
                        self = .init(
                            state: .finished(
                                .init(
                                    iteratorInitialized: channeling.iteratorInitialized,
                                    sequenceInitialized: channeling.sequenceInitialized,
                                    sourceFinished: true
                                )
                            )
                        )

                        return .failProducersAndCallOnTerminations(
                            channeling.suspendedProducers._drainContinuations(),
                            channeling.onTerminations
                        )
                    }
                    self = .init(state: .channeling(channeling))
                    return nil

                case .sourceFinished(let sourceFinished):
                    guard sourceFinished.sequenceInitialized else {
                        self = .init(
                            state: .finished(
                                .init(
                                    iteratorInitialized: sourceFinished.iteratorInitialized,
                                    sequenceInitialized: sourceFinished.sequenceInitialized,
                                    sourceFinished: true
                                )
                            )
                        )

                        return .callOnTerminations(sourceFinished.onTerminations)
                    }
                    self = .init(state: .sourceFinished(sourceFinished))
                    return nil

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    return .none
                }
            }

            @inlinable
            mutating func iteratorInitialized() {
                switch consume self._state {
                case .channeling(var channeling):
                    if channeling.iteratorInitialized {
                        fatalError("Only a single AsyncIterator can be created")
                    } else {
                        channeling.iteratorInitialized = true
                        self = .init(state: .channeling(channeling))
                    }

                case .sourceFinished(var sourceFinished):
                    if sourceFinished.iteratorInitialized {
                        fatalError("Only a single AsyncIterator can be created")
                    } else {
                        sourceFinished.iteratorInitialized = true
                        self = .init(state: .sourceFinished(sourceFinished))
                    }

                case .finished(let finished):
                    if finished.iteratorInitialized {
                        fatalError("Only a single AsyncIterator can be created")
                    } else {
                        self = .init(
                            state: .finished(
                                .init(
                                    iteratorInitialized: true,
                                    sequenceInitialized: true,
                                    sourceFinished: finished.sourceFinished
                                )
                            )
                        )
                    }
                }
            }

            @usableFromInline
            enum IteratorDeinitializedAction: Sendable {
                case callOnTerminations(_TinyArray<(UInt64, @Sendable () -> Void)>)
                case failProducersAndCallOnTerminations(
                    _TinyArray<_MultiProducerSingleConsumerSuspendedProducer>,
                    _TinyArray<(UInt64, @Sendable () -> Void)>
                )
            }

            @inlinable
            mutating func iteratorDeinitialized() -> IteratorDeinitializedAction? {
                switch consume self._state {
                case .channeling(var channeling):
                    if channeling.iteratorInitialized {
                        self = .init(
                            state: .finished(
                                .init(
                                    iteratorInitialized: true,
                                    sequenceInitialized: true,
                                    sourceFinished: false
                                )
                            )
                        )

                        return .failProducersAndCallOnTerminations(
                            channeling.suspendedProducers._drainContinuations(),
                            channeling.onTerminations
                        )
                    } else {
                        fatalError("MultiProducerSingleConsumerAsyncChannel internal inconsistency")
                    }

                case .sourceFinished(let sourceFinished):
                    if sourceFinished.iteratorInitialized {
                        self = .init(
                            state: .finished(
                                .init(
                                    iteratorInitialized: true,
                                    sequenceInitialized: true,
                                    sourceFinished: true
                                )
                            )
                        )

                        return .callOnTerminations(sourceFinished.onTerminations)
                    } else {
                        fatalError("MultiProducerSingleConsumerAsyncChannel internal inconsistency")
                    }

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    return .none
                }
            }

            @usableFromInline
            enum SendAction: ~Copyable {
                case returnProduceMore
                case returnEnqueue(
                    callbackToken: UInt64
                )
                case resumeConsumerAndReturnProduceMore(
                    continuation: UnsafeContinuation<Element?, Error>,
                    element: SendableConsumeOnceBox<Element>
                )
                case resumeConsumerAndReturnEnqueue(
                    continuation: UnsafeContinuation<Element?, Error>,
                    element: SendableConsumeOnceBox<Element>,
                    callbackToken: UInt64
                )
                case throwFinishedError
            }

            @inlinable
            mutating func send(_ sequence: sending some Swift.Sequence<Element>) -> sending SendAction {
                switch consume self._state {
                case .channeling(var channeling):
                    let bufferCountBeforeAppend = channeling.buffer.count
                    channeling.buffer
                        .append(
                            copying: sequence.map { element in
                                nonisolated(unsafe) let disconnectedElement = element
                                return SendableConsumeOnceBox(wrapped: disconnectedElement)
                            }
                        )
                    var shouldProduceMore = channeling.backpressureStrategy.didSend(
                        buffer: channeling.buffer,
                        from: bufferCountBeforeAppend
                    )
                    channeling.hasOutstandingDemand = shouldProduceMore

                    guard let consumerContinuation = channeling.consumerContinuation else {
                        let callbackToken = shouldProduceMore ? nil : channeling.nextCallbackToken()
                        self = .init(state: .channeling(channeling))

                        guard let callbackToken else {
                            return .returnProduceMore
                        }
                        return .returnEnqueue(callbackToken: callbackToken)
                    }
                    guard let element = channeling.buffer.popFirst() else {
                        let callbackToken = shouldProduceMore ? nil : channeling.nextCallbackToken()
                        self = .init(state: .channeling(channeling))

                        guard let callbackToken else {
                            return .returnProduceMore
                        }
                        return .returnEnqueue(callbackToken: callbackToken)
                    }
                    nonisolated(unsafe) let disconnectedElement = element
                    shouldProduceMore = channeling.backpressureStrategy.didConsume(element: element)
                    channeling.hasOutstandingDemand = shouldProduceMore

                    channeling.consumerContinuation = nil
                    let callbackToken = shouldProduceMore ? nil : channeling.nextCallbackToken()
                    self = .init(state: .channeling(channeling))

                    guard let callbackToken else {
                        return .resumeConsumerAndReturnProduceMore(
                            continuation: consumerContinuation,
                            element: disconnectedElement
                        )
                    }
                    return .resumeConsumerAndReturnEnqueue(
                        continuation: consumerContinuation,
                        element: disconnectedElement,
                        callbackToken: callbackToken
                    )

                case .sourceFinished(let sourceFinished):
                    self = .init(state: .sourceFinished(sourceFinished))

                    return .throwFinishedError

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    return .throwFinishedError
                }
            }

            @usableFromInline
            enum EnqueueProducerAction: ~Copyable, Sendable {
                case resumeProducer(Disconnected<(Result<Void, Error>) -> Void>)
                case resumeProducerWithError(Disconnected<(Result<Void, Error>) -> Void>, Error)
            }

            @inlinable
            mutating func enqueueProducer(
                callbackToken: UInt64,
                onProduceMore: sending @escaping (Result<Void, Error>) -> Void
            ) -> EnqueueProducerAction? {
                switch consume self._state {
                case .channeling(var channeling):
                    if let index = (0..<channeling.cancelledAsyncProducers.count).first(where: { channeling.cancelledAsyncProducers[$0] == callbackToken }) {
                        channeling.cancelledAsyncProducers.remove(at: index)
                        self = .init(state: .channeling(channeling))

                        return .resumeProducerWithError(.init(value: onProduceMore), CancellationError())
                    } else if channeling.hasOutstandingDemand {
                        self = .init(state: .channeling(channeling))

                        return .resumeProducer(.init(value: onProduceMore))
                    } else {
                        channeling.suspendedProducers.append((callbackToken, .closure(onProduceMore)))
                        self = .init(state: .channeling(channeling))

                        return .none
                    }

                case .sourceFinished(let sourceFinished):
                    self = .init(state: .sourceFinished(sourceFinished))

                    return .resumeProducerWithError(
                        .init(value: onProduceMore),
                        MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError()
                    )

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    return .resumeProducerWithError(
                        .init(value: onProduceMore),
                        MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError()
                    )
                }
            }

            @usableFromInline
            enum EnqueueContinuationAction: Sendable {
                case resumeProducer(UnsafeContinuation<Void, any Swift.Error>)
                case resumeProducerWithError(UnsafeContinuation<Void, any Swift.Error>, Error)
            }

            @inlinable
            mutating func enqueueContinuation(
                callbackToken: UInt64,
                continuation: UnsafeContinuation<Void, any Swift.Error>
            ) -> EnqueueContinuationAction? {
                switch consume self._state {
                case .channeling(var channeling):
                    if let index = (0..<channeling.cancelledAsyncProducers.count).first(where: { channeling.cancelledAsyncProducers[$0] == callbackToken }) {
                        channeling.cancelledAsyncProducers.remove(at: index)
                        self = .init(state: .channeling(channeling))

                        return .resumeProducerWithError(continuation, CancellationError())
                    } else if channeling.hasOutstandingDemand {
                        self = .init(state: .channeling(channeling))

                        return .resumeProducer(continuation)
                    } else {
                        channeling.suspendedProducers.append((callbackToken, .continuation(continuation)))
                        self = .init(state: .channeling(channeling))

                        return .none
                    }

                case .sourceFinished(let sourceFinished):
                    self = .init(state: .sourceFinished(sourceFinished))

                    return .resumeProducerWithError(continuation, MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError())

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    return .resumeProducerWithError(continuation, MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError())
                }
            }

            @usableFromInline
            enum CancelProducerAction: Sendable {
                case resumeProducerWithCancellationError(_MultiProducerSingleConsumerSuspendedProducer)
            }

            @inlinable
            mutating func cancelProducer(
                callbackToken: UInt64
            ) -> CancelProducerAction? {
                switch consume self._state {
                case .channeling(var channeling):
                    guard let index = (0..<channeling.suspendedProducers.count).first(where: { channeling.suspendedProducers[$0].0 == callbackToken }) else {
                        channeling.cancelledAsyncProducers.append(callbackToken)
                        self = .init(state: .channeling(channeling))

                        return .none
                    }
                    let continuation = channeling.suspendedProducers.remove(at: index).1
                    self = .init(state: .channeling(channeling))

                    return .resumeProducerWithCancellationError(continuation)

                case .sourceFinished(let sourceFinished):
                    self = .init(state: .sourceFinished(sourceFinished))

                    return .none

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    return .none
                }
            }

            @usableFromInline
            enum FinishAction: Sendable {
                case callOnTerminations(_TinyArray<(UInt64, @Sendable () -> Void)>)
                case resumeConsumerAndCallOnTerminations(
                    consumerContinuation: UnsafeContinuation<Element?, Error>,
                    failure: Failure?,
                    onTerminations: _TinyArray<(UInt64, @Sendable () -> Void)>
                )
                case resumeProducers(
                    producerContinuations: _TinyArray<_MultiProducerSingleConsumerSuspendedProducer>
                )
            }

            @inlinable
            mutating func finish(_ failure: Failure?) -> FinishAction? {
                switch consume self._state {
                case .channeling(var channeling):
                    guard let consumerContinuation = channeling.consumerContinuation else {
                        self = .init(
                            state: .sourceFinished(
                                .init(
                                    iteratorInitialized: channeling.iteratorInitialized,
                                    sequenceInitialized: channeling.sequenceInitialized,
                                    buffer: channeling.buffer,
                                    failure: failure,
                                    onTerminations: channeling.onTerminations,
                                    nextSourceID: channeling._nextSourceID
                                )
                            )
                        )

                        return .resumeProducers(
                            producerContinuations: channeling.suspendedProducers._drainContinuations()
                        )
                    }
                    precondition(channeling.buffer.isEmpty, "Expected an empty buffer")

                    self = .init(
                        state: .finished(
                            .init(
                                iteratorInitialized: channeling.iteratorInitialized,
                                sequenceInitialized: channeling.sequenceInitialized,
                                sourceFinished: true
                            )
                        )
                    )

                    return .resumeConsumerAndCallOnTerminations(
                        consumerContinuation: consumerContinuation,
                        failure: failure,
                        onTerminations: channeling.onTerminations
                    )

                case .sourceFinished(let sourceFinished):
                    self = .init(state: .sourceFinished(sourceFinished))

                    return .none

                case .finished(var finished):
                    finished.sourceFinished = true
                    self = .init(state: .finished(finished))
                    return .none
                }
            }

            @usableFromInline
            enum NextAction: ~Copyable, Sendable {
                case returnElement(Disconnected<Element>)
                case returnElementAndResumeProducers(
                    Disconnected<Element>,
                    _TinyArray<_MultiProducerSingleConsumerSuspendedProducer>
                )
                case returnFailureAndCallOnTerminations(
                    Failure?,
                    _TinyArray<(UInt64, @Sendable () -> Void)>
                )
                case returnNil
                case suspendTask
            }

            @inlinable
            mutating func next() -> NextAction {
                switch consume self._state {
                case .channeling(var channeling):
                    guard channeling.consumerContinuation == nil else {
                        fatalError("MultiProducerSingleConsumerAsyncChannel internal inconsistency")
                    }

                    guard let element = channeling.buffer.popFirst() else {
                        self = .init(state: .channeling(channeling))

                        return .suspendTask
                    }
                    let shouldProduceMore = channeling.backpressureStrategy.didConsume(element: element)
                    channeling.hasOutstandingDemand = shouldProduceMore

                    guard shouldProduceMore else {
                        self = .init(state: .channeling(channeling))

                        return .returnElement(Disconnected(value: element.take()))
                    }
                    let producers = channeling.suspendedProducers._drainContinuations()
                    self = .init(state: .channeling(channeling))

                    return .returnElementAndResumeProducers(Disconnected(value: element.take()), producers)

                case .sourceFinished(var sourceFinished):
                    guard let element = sourceFinished.buffer.popFirst() else {
                        self = .init(
                            state: .finished(
                                .init(
                                    iteratorInitialized: sourceFinished.iteratorInitialized,
                                    sequenceInitialized: sourceFinished.sequenceInitialized,
                                    sourceFinished: true
                                )
                            )
                        )

                        return .returnFailureAndCallOnTerminations(
                            sourceFinished.failure,
                            sourceFinished.onTerminations
                        )
                    }
                    self = .init(state: .sourceFinished(sourceFinished))

                    return .returnElement(Disconnected(value: element.take()))

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    return .returnNil
                }
            }

            @usableFromInline
            enum SuspendNextAction: ~Copyable, Sendable {
                @usableFromInline
                struct ResumeElement: ~Copyable, Sendable {
                    @usableFromInline let continuation: UnsafeContinuation<Element?, Error>
                    @usableFromInline var element: Disconnected<Element>

                    @inlinable
                    init(
                        continuation: UnsafeContinuation<Element?, Error>,
                        element: consuming Disconnected<Element>
                    ) {
                        self.continuation = continuation
                        self.element = element
                    }
                }
                @usableFromInline
                struct ResumeElementAndProducers: ~Copyable, Sendable {
                    @usableFromInline let continuation: UnsafeContinuation<Element?, Error>
                    @usableFromInline var element: Disconnected<Element>
                    @usableFromInline let producerContinuations: _TinyArray<_MultiProducerSingleConsumerSuspendedProducer>

                    @inlinable
                    init(
                        continuation: UnsafeContinuation<Element?, Error>,
                        element: consuming Disconnected<Element>,
                        producerContinuations: _TinyArray<_MultiProducerSingleConsumerSuspendedProducer>
                    ) {
                        self.continuation = continuation
                        self.element = element
                        self.producerContinuations = producerContinuations
                    }
                }
                @usableFromInline
                struct ResumeFailure: ~Copyable, Sendable {
                    @usableFromInline let continuation: UnsafeContinuation<Element?, Error>
                    @usableFromInline let failure: Failure?
                    @usableFromInline let onTerminations: _TinyArray<(UInt64, @Sendable () -> Void)>

                    @inlinable
                    init(
                        continuation: UnsafeContinuation<Element?, Error>,
                        failure: Failure?,
                        onTerminations: _TinyArray<(UInt64, @Sendable () -> Void)>
                    ) {
                        self.continuation = continuation
                        self.failure = failure
                        self.onTerminations = onTerminations
                    }
                }
                case resumeConsumerWithElement(ResumeElement)
                case resumeConsumerWithElementAndProducers(ResumeElementAndProducers)
                case resumeConsumerWithFailureAndCallOnTerminations(ResumeFailure)
                case resumeConsumerWithNil(UnsafeContinuation<Element?, Error>)
            }

            @inlinable
            mutating func suspendNext(continuation: UnsafeContinuation<Element?, Error>) -> SuspendNextAction? {
                switch consume self._state {
                case .channeling(var channeling):
                    guard channeling.consumerContinuation == nil else {
                        fatalError("MultiProducerSingleConsumerAsyncChannel internal inconsistency")
                    }

                    guard let element = channeling.buffer.popFirst() else {
                        channeling.consumerContinuation = continuation
                        self = .init(state: .channeling(channeling))

                        return .none
                    }

                    let shouldProduceMore = channeling.backpressureStrategy.didConsume(element: element)
                    channeling.hasOutstandingDemand = shouldProduceMore

                    guard shouldProduceMore else {
                        self = .init(state: .channeling(channeling))

                        return .resumeConsumerWithElement(
                            .init(continuation: continuation, element: Disconnected(value: element.take()))
                        )
                    }
                    let producers = channeling.suspendedProducers._drainContinuations()
                    self = .init(state: .channeling(channeling))

                    return .resumeConsumerWithElementAndProducers(
                        .init(
                            continuation: continuation,
                            element: Disconnected(value: element.take()),
                            producerContinuations: producers
                        )
                    )

                case .sourceFinished(var sourceFinished):
                    guard let element = sourceFinished.buffer.popFirst() else {
                        self = .init(
                            state: .finished(
                                .init(
                                    iteratorInitialized: sourceFinished.iteratorInitialized,
                                    sequenceInitialized: sourceFinished.sequenceInitialized,
                                    sourceFinished: true
                                )
                            )
                        )

                        return .resumeConsumerWithFailureAndCallOnTerminations(
                            .init(
                                continuation: continuation,
                                failure: sourceFinished.failure,
                                onTerminations: sourceFinished.onTerminations
                            )
                        )
                    }
                    self = .init(state: .sourceFinished(sourceFinished))

                    return .resumeConsumerWithElement(
                        .init(continuation: continuation, element: Disconnected(value: element.take()))
                    )

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    return .resumeConsumerWithNil(continuation)
                }
            }

            @usableFromInline
            enum CancelNextAction: Sendable {
                case resumeConsumerWithNilAndCallOnTerminations(
                    UnsafeContinuation<Element?, Error>,
                    _TinyArray<(UInt64, @Sendable () -> Void)>
                )
                case failProducersAndCallOnTerminations(
                    _TinyArray<_MultiProducerSingleConsumerSuspendedProducer>,
                    _TinyArray<(UInt64, @Sendable () -> Void)>
                )
            }

            @inlinable
            mutating func cancelNext() -> CancelNextAction? {
                switch consume self._state {
                case .channeling(var channeling):
                    self = .init(
                        state: .finished(
                            .init(
                                iteratorInitialized: channeling.iteratorInitialized,
                                sequenceInitialized: channeling.sequenceInitialized,
                                sourceFinished: false
                            )
                        )
                    )

                    guard let consumerContinuation = channeling.consumerContinuation else {
                        return .failProducersAndCallOnTerminations(
                            channeling.suspendedProducers._drainContinuations(),
                            channeling.onTerminations
                        )
                    }
                    precondition(
                        channeling.suspendedProducers.isEmpty,
                        "Internal inconsistency. Unexpected producer continuations."
                    )
                    return .resumeConsumerWithNilAndCallOnTerminations(
                        consumerContinuation,
                        channeling.onTerminations
                    )

                case .sourceFinished(let sourceFinished):
                    self = .init(state: .sourceFinished(sourceFinished))

                    return .none

                case .finished(let finished):
                    self = .init(state: .finished(finished))

                    return .none
                }
            }
        }
    }
#endif
