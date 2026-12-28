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
    @usableFromInline
    enum _MultiProducerSingleConsumerSuspendedProducer: @unchecked Sendable {
        case closure((Result<Void, Error>) -> Void)
        case continuation(UnsafeContinuation<Void, Error>)
    }
#endif
