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

    @available(AsyncAlgorithms 1.1, *)
    extension MultiProducerSingleConsumerAsyncChannel {
        @usableFromInline
        final class _Storage: Sendable {
            @usableFromInline
            let _stateMachine: Mutex<_StateMachine>

            @inlinable
            init(
                backpressureStrategy: _InternalBackpressureStrategy
            ) {
                self._stateMachine = Mutex<_StateMachine>(_StateMachine(backpressureStrategy: backpressureStrategy))
            }

            func setOnTerminationCallback(
                sourceID: UInt64,
                callback: (@Sendable () -> Void)?
            ) {
                let action = self._stateMachine.withLock {
                    $0.setOnTerminationCallback(sourceID: sourceID, callback: callback)
                }

                switch action {
                case .callOnTermination(let onTermination):
                    onTermination()

                case .none:
                    break
                }
            }

            func channelDeinitialized() {
                let action = self._stateMachine.withLock {
                    $0.channelDeinitialized()
                }

                switch action {
                case .callOnTerminations(let onTerminations):
                    onTerminations.forEach { $0.1() }

                case .failProducersAndCallOnTerminations(let producerContinuations, let onTerminations):
                    for producerContinuation in producerContinuations {
                        switch producerContinuation {
                        case .closure(let onProduceMore):
                            onProduceMore(.failure(MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError()))

                        case .continuation(let continuation):
                            continuation.resume(throwing: MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError())
                        }
                    }
                    onTerminations.forEach { $0.1() }

                case .none:
                    break
                }
            }

            func sequenceInitialized() {
                self._stateMachine.withLock {
                    $0.sequenceInitialized()
                }
            }

            func sequenceDeinitialized() {
                let action = self._stateMachine.withLock {
                    $0.sequenceDeinitialized()
                }

                switch action {
                case .callOnTerminations(let onTerminations):
                    onTerminations.forEach { $0.1() }

                case .failProducersAndCallOnTerminations(let producerContinuations, let onTerminations):
                    for producerContinuation in producerContinuations {
                        switch producerContinuation {
                        case .closure(let onProduceMore):
                            onProduceMore(.failure(MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError()))

                        case .continuation(let continuation):
                            continuation.resume(throwing: MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError())
                        }
                    }
                    onTerminations.forEach { $0.1() }

                case .none:
                    break
                }
            }

            func iteratorInitialized() {
                self._stateMachine.withLock {
                    $0.iteratorInitialized()
                }
            }

            func iteratorDeinitialized() {
                let action = self._stateMachine.withLock {
                    $0.iteratorDeinitialized()
                }

                switch action {
                case .callOnTerminations(let onTerminations):
                    onTerminations.forEach { $0.1() }

                case .failProducersAndCallOnTerminations(let producerContinuations, let onTerminations):
                    for producerContinuation in producerContinuations {
                        switch producerContinuation {
                        case .closure(let onProduceMore):
                            onProduceMore(.failure(MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError()))

                        case .continuation(let continuation):
                            continuation.resume(throwing: MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError())
                        }
                    }
                    onTerminations.forEach { $0.1() }

                case .none:
                    break
                }
            }

            func sourceInitialized() -> UInt64 {
                self._stateMachine.withLock {
                    $0.sourceInitialized()
                }
            }

            func sourceDeinitialized() {
                let action = self._stateMachine.withLock {
                    $0.sourceDeinitialized()
                }

                switch action {
                case .resumeConsumerAndCallOnTerminations(let consumerContinuation, let failure, let onTerminations):
                    switch failure {
                    case .some(let error):
                        consumerContinuation.resume(throwing: error)

                    case .none:
                        consumerContinuation.resume(returning: nil)
                    }

                    onTerminations.forEach { $0.1() }

                case .none:
                    break
                }
            }

            @inlinable
            func send(
                contentsOf sequence: sending some Swift.Sequence<Element>
            ) throws -> MultiProducerSingleConsumerAsyncChannel<Element, Failure>.Source.SendResult {
                var optionalSequence = Disconnected(value: Optional(sequence))
                let action = self._stateMachine.withLock {
                    guard let sequence = optionalSequence.swap(newValue: nil) else { preconditionFailure("The lock ran its body twice") }
                    return $0.send(sequence)
                }

                switch action {
                case .returnProduceMore:
                    return .produceMore

                case .returnEnqueue(let callbackToken):
                    return .enqueueCallback(.init(id: callbackToken, storage: self))

                case .resumeConsumerAndReturnProduceMore(let continuation, let element):
                    continuation.resume(returning: element.take())
                    return .produceMore

                case .resumeConsumerAndReturnEnqueue(let continuation, let element, let callbackToken):
                    continuation.resume(returning: element.take())
                    return .enqueueCallback(.init(id: callbackToken, storage: self))

                case .throwFinishedError:
                    throw MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError()
                }
            }

            @inlinable
            func enqueueProducer(
                callbackToken: UInt64,
                continuation: UnsafeContinuation<Void, any Swift.Error>
            ) {
                let action = self._stateMachine.withLock {
                    $0.enqueueContinuation(callbackToken: callbackToken, continuation: continuation)
                }

                switch action {
                case .resumeProducer(let continuation):
                    continuation.resume()

                case .resumeProducerWithError(let continuation, let error):
                    continuation.resume(throwing: error)

                case .none:
                    break
                }
            }

            @inlinable
            func enqueueProducer(
                callbackToken: UInt64,
                onProduceMore: sending @escaping (Result<Void, Error>) -> Void
            ) {
                var optionalOnProduceMore = Disconnected(value: Optional(onProduceMore))
                let action = self._stateMachine.withLock {
                    guard let onProduceMore = optionalOnProduceMore.swap(newValue: nil) else { preconditionFailure("The lock ran its body twice") }
                    return $0.enqueueProducer(callbackToken: callbackToken, onProduceMore: onProduceMore)
                }

                switch consume action {
                case .resumeProducer(let onProduceMore):
                    let onProduceMore = onProduceMore.take()
                    onProduceMore(Result<Void, Error>.success(()))

                case .resumeProducerWithError(let onProduceMore, let error):
                    let onProduceMore = onProduceMore.take()
                    onProduceMore(Result<Void, Error>.failure(error))

                case .none:
                    break
                }
            }

            @inlinable
            func cancelProducer(
                callbackToken: UInt64
            ) {
                let action = self._stateMachine.withLock {
                    $0.cancelProducer(callbackToken: callbackToken)
                }

                switch action {
                case .resumeProducerWithCancellationError(let onProduceMore):
                    switch onProduceMore {
                    case .closure(let onProduceMore):
                        onProduceMore(.failure(CancellationError()))

                    case .continuation(let continuation):
                        continuation.resume(throwing: CancellationError())
                    }

                case .none:
                    break
                }
            }

            @inlinable
            func finish(_ failure: Failure?) {
                let action = self._stateMachine.withLock {
                    $0.finish(failure)
                }

                switch action {
                case .callOnTerminations(let onTerminations):
                    onTerminations.forEach { $0.1() }

                case .resumeConsumerAndCallOnTerminations(let consumerContinuation, let failure, let onTerminations):
                    switch failure {
                    case .some(let error):
                        consumerContinuation.resume(throwing: error)

                    case .none:
                        consumerContinuation.resume(returning: nil)
                    }

                    onTerminations.forEach { $0.1() }

                case .resumeProducers(let producerContinuations):
                    for producerContinuation in producerContinuations {
                        switch producerContinuation {
                        case .closure(let onProduceMore):
                            onProduceMore(.failure(MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError()))

                        case .continuation(let continuation):
                            continuation.resume(throwing: MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError())
                        }
                    }

                case .none:
                    break
                }
            }

            @inlinable
            func next(isolation: isolated (any Actor)? = #isolation) async throws -> Element? {
                let action = self._stateMachine.withLock {
                    $0.next()
                }

                switch consume action {
                case .returnElement(let element):
                    return element.take()

                case .returnElementAndResumeProducers(let element, let producerContinuations):
                    for producerContinuation in producerContinuations {
                        switch producerContinuation {
                        case .closure(let onProduceMore):
                            onProduceMore(.success(()))

                        case .continuation(let continuation):
                            continuation.resume()
                        }
                    }

                    return element.take()

                case .returnFailureAndCallOnTerminations(let failure, let onTerminations):
                    onTerminations.forEach { $0.1() }
                    switch failure {
                    case .some(let error):
                        throw error

                    case .none:
                        return nil
                    }

                case .returnNil:
                    return nil

                case .suspendTask:
                    return try await self.suspendNext()
                }
            }

            @inlinable
            func suspendNext(isolation: isolated (any Actor)? = #isolation) async throws -> Element? {
                try await withTaskCancellationHandler {
                    try await withUnsafeThrowingContinuation { (continuation: UnsafeContinuation<Element?, Error>) in
                        let action = self._stateMachine.withLock {
                            $0.suspendNext(continuation: continuation)
                        }

                        switch consume action {
                        case .resumeConsumerWithElement(let payload):
                            let element = payload.element.take()
                            payload.continuation.resume(returning: element)

                        case .resumeConsumerWithElementAndProducers(let payload):
                            let element = payload.element.take()
                            payload.continuation.resume(returning: element)
                            for producerContinuation in payload.producerContinuations {
                                switch producerContinuation {
                                case .closure(let onProduceMore):
                                    onProduceMore(.success(()))

                                case .continuation(let continuation):
                                    continuation.resume()
                                }
                            }

                        case .resumeConsumerWithFailureAndCallOnTerminations(let payload):
                            if let error = payload.failure {
                                payload.continuation.resume(throwing: error)
                            } else {
                                payload.continuation.resume(returning: nil)
                            }
                            payload.onTerminations.forEach { $0.1() }

                        case .resumeConsumerWithNil(let continuation):
                            continuation.resume(returning: nil)

                        case .none:
                            break
                        }
                    }
                } onCancel: {
                    let action = self._stateMachine.withLock {
                        $0.cancelNext()
                    }

                    switch action {
                    case .resumeConsumerWithNilAndCallOnTerminations(let continuation, let onTerminations):
                        continuation.resume(returning: nil)
                        onTerminations.forEach { $0.1() }

                    case .failProducersAndCallOnTerminations(let producerContinuations, let onTerminations):
                        for producerContinuation in producerContinuations {
                            switch producerContinuation {
                            case .closure(let onProduceMore):
                                onProduceMore(.failure(MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError()))

                            case .continuation(let continuation):
                                continuation.resume(throwing: MultiProducerSingleConsumerAsyncChannelAlreadyFinishedError())
                            }
                        }
                        onTerminations.forEach { $0.1() }

                    case .none:
                        break
                    }
                }
            }
        }
    }
#endif
