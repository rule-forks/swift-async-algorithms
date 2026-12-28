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
        enum _InternalBackpressureStrategy: Sendable, CustomStringConvertible {
            @usableFromInline
            struct _Watermark: Sendable, CustomStringConvertible {
                @usableFromInline
                let _low: Int

                @usableFromInline
                let _high: Int

                @usableFromInline
                var _currentWatermark: Int = 0

                @usableFromInline
                let _waterLevelForElement: (@Sendable (borrowing Element) -> Int)?

                @usableFromInline
                var description: String {
                    "watermark(\(self._currentWatermark))"
                }

                init(low: Int, high: Int, waterLevelForElement: (@Sendable (borrowing Element) -> Int)?) {
                    precondition(low <= high)
                    self._low = low
                    self._high = high
                    self._waterLevelForElement = waterLevelForElement
                }

                @inlinable
                mutating func didSend(buffer: borrowing UniqueDeque<SendableConsumeOnceBox<Element>>, from start: Int) -> Bool {
                    if let waterLevelForElement = self._waterLevelForElement {
                        for index in start..<buffer.count {
                            guard let element = buffer[index].wrapped else { preconditionFailure("A buffered element was taken") }
                            self._currentWatermark += waterLevelForElement(element)
                        }
                    } else {
                        self._currentWatermark += buffer.count - start
                    }
                    precondition(self._currentWatermark >= 0)
                    return self._currentWatermark < self._high
                }

                @inlinable
                mutating func didConsume(element: SendableConsumeOnceBox<Element>) -> Bool {
                    if let waterLevelForElement = self._waterLevelForElement {
                        guard let wrapped = element.wrapped else { preconditionFailure("A buffered element was taken") }
                        self._currentWatermark -= waterLevelForElement(wrapped)
                    } else {
                        self._currentWatermark -= 1
                    }
                    precondition(self._currentWatermark >= 0)
                    return self._currentWatermark < self._low
                }
            }

            case watermark(_Watermark)

            @usableFromInline
            var description: String {
                switch consume self {
                case .watermark(let strategy):
                    return strategy.description
                }
            }

            @inlinable
            mutating func didSend(buffer: borrowing UniqueDeque<SendableConsumeOnceBox<Element>>, from start: Int) -> Bool {
                switch consume self {
                case .watermark(var strategy):
                    let result = strategy.didSend(buffer: buffer, from: start)
                    self = .watermark(strategy)
                    return result
                }
            }

            @inlinable
            mutating func didConsume(element: SendableConsumeOnceBox<Element>) -> Bool {
                switch consume self {
                case .watermark(var strategy):
                    let result = strategy.didConsume(element: element)
                    self = .watermark(strategy)
                    return result
                }
            }
        }
    }

    @available(AsyncAlgorithms 1.1, *)
    extension UniqueDeque {
        @inlinable
        mutating func _drainContinuations() -> _TinyArray<_MultiProducerSingleConsumerSuspendedProducer>
        where Element == (UInt64, _MultiProducerSingleConsumerSuspendedProducer) {
            var producers = _TinyArray<_MultiProducerSingleConsumerSuspendedProducer>()
            while let (_, producer) = self.popFirst() {
                producers.append(producer)
            }
            return producers
        }
    }
#endif
