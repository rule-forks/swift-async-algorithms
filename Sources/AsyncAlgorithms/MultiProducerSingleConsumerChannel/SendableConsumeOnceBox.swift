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

    @usableFromInline
    struct SendableConsumeOnceBox<Wrapped> {
        @usableFromInline
        var wrapped: Optional<Wrapped>

        @inlinable
        init(wrapped: consuming sending Wrapped) {
            self.wrapped = .some(wrapped)
        }
    }

    extension SendableConsumeOnceBox {

        @inlinable
        consuming func take() -> sending Wrapped {
            nonisolated(unsafe) let value: Wrapped
            value = self.wrapped.take() ?? { preconditionFailure("The element was taken twice") }()
            return value
        }
    }
#endif
